#include <arpa/inet.h>
#include <array>
#include <csignal>
#include <iostream>
#include <memory>
#include <mutex>
#include <netinet/in.h>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <unistd.h>

#include "pubsub_protocol.hpp"

using pubsub::json;

struct TransparentStringHash {
    using is_transparent = void;

    std::size_t operator()(std::string_view value) const noexcept {
        return std::hash<std::string_view>{}(value);
    }
};

struct Client {
    explicit Client(int socket_fd) : socket_fd(socket_fd) {}
    int socket_fd;
    std::string id;
    std::mutex send_mutex;
};

class Broker {
public:
    bool connect(const std::shared_ptr<Client>& client, const std::string& client_id) {
        std::lock_guard lock(clients_mutex_);
        if (clients_.contains(client_id)) return false;
        client->id = client_id;
        clients_[client_id] = client;
        return true;
    }

    void subscribe(const std::shared_ptr<Client>& client, const std::vector<std::string>& topics) {
        for (const auto& topic : topics) {
            auto& shard = shard_for(topic);
            std::lock_guard lock(shard.mutex);
            shard.subscriptions[topic][client->id] = client;
        }
    }

    void unsubscribe(const std::string& client_id, const std::vector<std::string>& topics) {
        for (const auto& topic : topics) {
            auto& shard = shard_for(topic);
            std::lock_guard lock(shard.mutex);
            if (auto it = shard.subscriptions.find(topic); it != shard.subscriptions.end()) {
                it->second.erase(client_id);
                if (it->second.empty()) shard.subscriptions.erase(it);
            }
        }
    }

    void publish(const std::string& sender, const std::string& topic, const json& payload) {
        thread_local std::vector<std::shared_ptr<Client>> recipients;
        collect_recipients(topic, recipients);

        const json message = {{"type", "MESSAGE"}, {"topic", topic},
                              {"payload", payload}, {"from", sender}};
        for (const auto& client : recipients) {
            std::lock_guard send_lock(client->send_mutex);
            if (!pubsub::send_json(client->socket_fd, message))
                std::cerr << "Could not deliver to " << client->id << '\n';
        }
    }

    void publish_binary(const std::string& sender, std::string_view topic,
                        std::string_view payload) {
        thread_local std::vector<std::shared_ptr<Client>> recipients;
        collect_recipients(topic, recipients);

        for (const auto& client : recipients) {
            std::lock_guard send_lock(client->send_mutex);
            if (!pubsub::send_binary_message(client->socket_fd, topic, sender, payload))
                std::cerr << "Could not deliver to " << client->id << '\n';
        }
    }

    void disconnect(const std::string& client_id) {
        if (client_id.empty()) return;
        {
            std::lock_guard lock(clients_mutex_);
            clients_.erase(client_id);
        }
        for (auto& shard : shards_) {
            std::lock_guard lock(shard.mutex);
            for (auto it = shard.subscriptions.begin(); it != shard.subscriptions.end();) {
                it->second.erase(client_id);
                it = it->second.empty() ? shard.subscriptions.erase(it) : std::next(it);
            }
        }
        std::cout << "Disconnected: " << client_id << '\n';
    }

private:
    using Subscribers = std::unordered_map<std::string, std::weak_ptr<Client>,
                                           TransparentStringHash, std::equal_to<>>;

    struct RoutingShard {
        std::mutex mutex;
        std::unordered_map<std::string, Subscribers, TransparentStringHash,
                           std::equal_to<>> subscriptions;
    };

    static constexpr std::size_t kRoutingShardCount = 64;

    RoutingShard& shard_for(std::string_view topic) {
        return shards_[TransparentStringHash{}(topic) % kRoutingShardCount];
    }

    void collect_recipients(std::string_view topic,
                            std::vector<std::shared_ptr<Client>>& recipients) {
        recipients.clear();
        auto& shard = shard_for(topic);
        std::lock_guard lock(shard.mutex);
        const auto subscribers = shard.subscriptions.find(topic);
        if (subscribers == shard.subscriptions.end()) return;
        recipients.reserve(subscribers->second.size());
        for (const auto& [client_id, weak_client] : subscribers->second) {
            (void)client_id;
            if (auto client = weak_client.lock()) recipients.push_back(std::move(client));
        }
    }

    std::mutex clients_mutex_;
    std::unordered_map<std::string, std::shared_ptr<Client>> clients_;
    std::array<RoutingShard, kRoutingShardCount> shards_;
};

bool read_topics(const json& message, std::vector<std::string>& topics) {
    if (!message.contains("topics") || !message["topics"].is_array()) return false;
    try {
        topics = message["topics"].get<std::vector<std::string>>();
        return !topics.empty();
    } catch (const json::type_error&) {
        return false;
    }
}

void send_to(const std::shared_ptr<Client>& client, const json& message) {
    std::lock_guard lock(client->send_mutex);
    pubsub::send_json(client->socket_fd, message);
}

void send_binary_ack_to(const std::shared_ptr<Client>& client) {
    std::lock_guard lock(client->send_mutex);
    pubsub::send_binary_ack(client->socket_fd);
}

void handle_client(const std::shared_ptr<Client>& client, Broker& broker) {
    json request;
    if (!pubsub::receive_json(client->socket_fd, request) || request.value("type", "") != "CONNECT" ||
        !request.contains("client_id") || !request["client_id"].is_string()) {
        send_to(client, pubsub::error("first message must be CONNECT with a string client_id"));
        close(client->socket_fd);
        return;
    }

    const std::string client_id = request["client_id"];
    if (client_id.empty() || !broker.connect(client, client_id)) {
        send_to(client, pubsub::error("client_id is empty or already connected"));
        close(client->socket_fd);
        return;
    }
    std::cout << "Connected: " << client_id << '\n';
    send_to(client, {{"type", "ACK"}, {"action", "CONNECT"}});

    pubsub::WireFrame frame;
    while (pubsub::receive_frame(client->socket_fd, frame)) {
        if (frame.binary) {
            pubsub::BinaryFrameView binary;
            if (!pubsub::decode_binary_frame(frame, binary) ||
                binary.type != pubsub::BinaryType::Publish) {
                send_to(client, pubsub::error("invalid binary publish frame"));
                continue;
            }
            broker.publish_binary(client_id, binary.topic, binary.payload);
            send_binary_ack_to(client);
            continue;
        }

        if (!pubsub::parse_json_frame(frame, request)) {
            send_to(client, pubsub::error("invalid JSON frame"));
            continue;
        }
        const std::string type = request.value("type", "");
        if (type == "SUBSCRIBE" || type == "UNSUBSCRIBE") {
            std::vector<std::string> topics;
            if (!read_topics(request, topics)) {
                send_to(client, pubsub::error("topics must be a non-empty array of strings"));
                continue;
            }
            if (type == "SUBSCRIBE") broker.subscribe(client, topics);
            else broker.unsubscribe(client_id, topics);
            send_to(client, {{"type", "ACK"}, {"action", type}, {"topics", topics}});
        } else if (type == "PUBLISH") {
            if (!request.contains("topic") || !request["topic"].is_string() || request["topic"].get<std::string>().empty() ||
                !request.contains("payload")) {
                send_to(client, pubsub::error("PUBLISH needs a non-empty string topic and payload"));
                continue;
            }
            const std::string topic = request["topic"];
            broker.publish(client_id, topic, request["payload"]);
            send_to(client, {{"type", "ACK"}, {"action", "PUBLISH"}, {"topic", topic}});
        } else if (type == "DISCONNECT") {
            send_to(client, {{"type", "ACK"}, {"action", "DISCONNECT"}});
            break;
        } else {
            send_to(client, pubsub::error("unknown message type"));
        }
    }

    broker.disconnect(client_id);
    close(client->socket_fd);
}

int main(int argc, char* argv[]) {
    std::signal(SIGPIPE, SIG_IGN);
    const int port = argc > 1 ? std::stoi(argv[1]) : 8080;
    const int server_socket = socket(AF_INET, SOCK_STREAM, 0);
    if (server_socket < 0) { perror("socket"); return 1; }
    const int opt = 1;
    setsockopt(server_socket, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY;
    address.sin_port = htons(port);
    if (bind(server_socket, reinterpret_cast<sockaddr*>(&address), sizeof(address)) < 0 || listen(server_socket, SOMAXCONN) < 0) {
        perror("bind/listen"); close(server_socket); return 1;
    }
    std::cout << "Broker listening on port " << port << '\n';
    Broker broker;
    while (true) {
        const int socket_fd = accept(server_socket, nullptr, nullptr);
        if (socket_fd < 0) continue;
        std::thread(handle_client, std::make_shared<Client>(socket_fd), std::ref(broker)).detach();
    }
}
