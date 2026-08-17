#include <arpa/inet.h>
#include <array>
#include <cerrno>
#include <csignal>
#include <cstdint>
#include <cstring>
#include <deque>
#include <iostream>
#include <memory>
#include <netinet/in.h>
#include <string>
#include <string_view>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unordered_map>
#include <vector>
#include <unistd.h>

#include "pubsub_protocol.hpp"

using pubsub::json;

namespace {

constexpr std::size_t kReadChunkSize = 64 * 1024;
constexpr int kMaxEvents = 256;

struct Client {
    explicit Client(int socket_fd) : socket_fd(socket_fd) { input.reserve(kReadChunkSize); }

    int socket_fd;
    std::string id;
    std::vector<char> input;
    std::size_t input_offset = 0;
    std::deque<std::string> output;
    std::size_t output_offset = 0;
    bool connected = false;
    bool close_after_write = false;
};

void write_u16(char* destination, std::size_t value) {
    const std::uint16_t network_value = htons(static_cast<std::uint16_t>(value));
    std::memcpy(destination, &network_value, sizeof(network_value));
}

void write_u32(char* destination, std::uint32_t value) {
    const std::uint32_t network_value = htonl(value);
    std::memcpy(destination, &network_value, sizeof(network_value));
}

std::string make_frame(std::string_view payload, bool binary = false) {
    std::string frame(4 + payload.size(), '\0');
    const std::uint32_t tagged_size = static_cast<std::uint32_t>(payload.size()) |
                                      (binary ? pubsub::kBinaryFrameFlag : 0U);
    write_u32(frame.data(), tagged_size);
    std::memcpy(frame.data() + 4, payload.data(), payload.size());
    return frame;
}

std::string make_json_frame(const json& message) {
    return make_frame(message.dump());
}

std::string make_binary_ack() {
    std::string frame(5, '\0');
    write_u32(frame.data(), pubsub::kBinaryFrameFlag | 1U);
    frame[4] = static_cast<char>(pubsub::BinaryType::PublishAck);
    return frame;
}

std::string make_binary_message(std::string_view topic, std::string_view sender,
                                std::string_view payload) {
    const std::size_t body_size = 5 + topic.size() + sender.size() + payload.size();
    std::string frame(4 + body_size, '\0');
    write_u32(frame.data(), pubsub::kBinaryFrameFlag |
                                static_cast<std::uint32_t>(body_size));
    frame[4] = static_cast<char>(pubsub::BinaryType::Message);
    write_u16(frame.data() + 5, topic.size());
    write_u16(frame.data() + 7, sender.size());
    char* destination = frame.data() + 9;
    std::memcpy(destination, topic.data(), topic.size());
    destination += topic.size();
    std::memcpy(destination, sender.data(), sender.size());
    destination += sender.size();
    std::memcpy(destination, payload.data(), payload.size());
    return frame;
}

bool read_topics(const json& message, std::vector<std::string>& topics) {
    if (!message.contains("topics") || !message["topics"].is_array()) return false;
    try {
        topics = message["topics"].get<std::vector<std::string>>();
        return !topics.empty();
    } catch (const json::type_error&) {
        return false;
    }
}

class EpollBroker {
public:
    explicit EpollBroker(int port) {
        listener_ = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
        if (listener_ < 0) throw std::runtime_error("socket failed");
        const int enabled = 1;
        setsockopt(listener_, SOL_SOCKET, SO_REUSEADDR, &enabled, sizeof(enabled));

        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = INADDR_ANY;
        address.sin_port = htons(port);
        if (bind(listener_, reinterpret_cast<sockaddr*>(&address), sizeof(address)) < 0 ||
            listen(listener_, SOMAXCONN) < 0) {
            throw std::runtime_error("bind/listen failed");
        }

        epoll_fd_ = epoll_create1(EPOLL_CLOEXEC);
        if (epoll_fd_ < 0) throw std::runtime_error("epoll_create1 failed");
        epoll_event event{};
        event.events = EPOLLIN;
        event.data.fd = listener_;
        if (epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, listener_, &event) < 0)
            throw std::runtime_error("epoll_ctl listener failed");
        std::cout << "Epoll broker listening on port " << port << '\n';
    }

    ~EpollBroker() {
        for (const auto& [fd, client] : clients_) close(fd);
        if (listener_ >= 0) close(listener_);
        if (epoll_fd_ >= 0) close(epoll_fd_);
    }

    void run() {
        std::array<epoll_event, kMaxEvents> events{};
        while (true) {
            const int ready = epoll_wait(epoll_fd_, events.data(), events.size(), -1);
            if (ready < 0) {
                if (errno == EINTR) continue;
                throw std::runtime_error("epoll_wait failed");
            }
            for (int index = 0; index < ready; ++index) {
                const int fd = events[index].data.fd;
                if (fd == listener_) {
                    accept_clients();
                    continue;
                }
                const auto found = clients_.find(fd);
                if (found == clients_.end()) continue;
                Client& client = *found->second;
                const std::uint32_t flags = events[index].events;
                bool keep = true;
                if ((flags & EPOLLIN) != 0) keep = read_client(client);
                if (keep && (flags & EPOLLOUT) != 0) keep = flush_output(client);
                if ((flags & (EPOLLERR | EPOLLHUP)) != 0) keep = false;
                if (!keep) remove_client(fd);
            }
        }
    }

private:
    void accept_clients() {
        while (true) {
            const int fd = accept4(listener_, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
            if (fd < 0) {
                if (errno == EINTR) continue;
                if (errno == EAGAIN || errno == EWOULDBLOCK) return;
                return;
            }
            epoll_event event{};
            event.events = EPOLLIN | EPOLLRDHUP;
            event.data.fd = fd;
            if (epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, fd, &event) < 0) {
                close(fd);
                continue;
            }
            clients_.emplace(fd, std::make_unique<Client>(fd));
        }
    }

    void update_interest(const Client& client) {
        epoll_event event{};
        event.events = EPOLLRDHUP;
        if (!client.close_after_write) event.events |= EPOLLIN;
        if (!client.output.empty()) event.events |= EPOLLOUT;
        event.data.fd = client.socket_fd;
        epoll_ctl(epoll_fd_, EPOLL_CTL_MOD, client.socket_fd, &event);
    }

    bool queue_frame(Client& client, std::string frame) {
        if (client.output.empty()) {
            while (true) {
                const ssize_t sent = send(client.socket_fd, frame.data(), frame.size(), MSG_NOSIGNAL);
                if (sent == static_cast<ssize_t>(frame.size())) return true;
                if (sent > 0) {
                    client.output_offset = static_cast<std::size_t>(sent);
                    break;
                }
                if (sent < 0 && errno == EINTR) continue;
                if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
                return false;
            }
        }
        client.output.push_back(std::move(frame));
        update_interest(client);
        return true;
    }

    bool flush_output(Client& client) {
        while (!client.output.empty()) {
            std::string& frame = client.output.front();
            const char* data = frame.data() + client.output_offset;
            const std::size_t remaining = frame.size() - client.output_offset;
            const ssize_t sent = send(client.socket_fd, data, remaining, MSG_NOSIGNAL);
            if (sent > 0) {
                client.output_offset += static_cast<std::size_t>(sent);
                if (client.output_offset == frame.size()) {
                    client.output.pop_front();
                    client.output_offset = 0;
                }
                continue;
            }
            if (sent < 0 && errno == EINTR) continue;
            if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
            return false;
        }
        update_interest(client);
        return !client.close_after_write || !client.output.empty();
    }

    bool read_client(Client& client) {
        std::array<char, kReadChunkSize> buffer;
        bool peer_closed = false;
        while (true) {
            const ssize_t received = recv(client.socket_fd, buffer.data(), buffer.size(), 0);
            if (received > 0) {
                client.input.insert(client.input.end(), buffer.data(), buffer.data() + received);
                continue;
            }
            if (received == 0) {
                peer_closed = true;
                break;
            }
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
            return false;
        }

        while (client.input.size() - client.input_offset >= sizeof(std::uint32_t)) {
            std::uint32_t network_size = 0;
            std::memcpy(&network_size, client.input.data() + client.input_offset,
                        sizeof(network_size));
            const std::uint32_t tagged_size = ntohl(network_size);
            const bool binary = (tagged_size & pubsub::kBinaryFrameFlag) != 0;
            const std::size_t size = tagged_size & ~pubsub::kBinaryFrameFlag;
            if (size == 0 || size > pubsub::kMaxFrameSize) return false;
            if (client.input.size() - client.input_offset < sizeof(network_size) + size) break;

            const std::string_view payload(client.input.data() + client.input_offset + 4, size);
            if (!process_frame(client, binary, payload)) return false;
            client.input_offset += 4 + size;
            if (client.close_after_write) break;
        }

        if (client.input_offset == client.input.size()) {
            client.input.clear();
            client.input_offset = 0;
        } else if (client.input_offset >= kReadChunkSize &&
                   client.input_offset * 2 >= client.input.size()) {
            client.input.erase(client.input.begin(), client.input.begin() + client.input_offset);
            client.input_offset = 0;
        }
        if (peer_closed) client.close_after_write = true;
        return !client.close_after_write || !client.output.empty();
    }

    bool process_frame(Client& client, bool binary, std::string_view payload) {
        if (binary) return process_binary(client, payload);

        json request;
        try {
            request = json::parse(payload);
        } catch (const json::parse_error&) {
            return queue_frame(client, make_json_frame(pubsub::error("invalid JSON frame")));
        }
        if (!request.is_object()) return false;

        const std::string type = request.value("type", "");
        if (!client.connected) {
            if (type != "CONNECT" || !request.contains("client_id") ||
                !request["client_id"].is_string()) {
                queue_frame(client, make_json_frame(
                    pubsub::error("first message must be CONNECT with a string client_id")));
                client.close_after_write = true;
                return true;
            }
            const std::string id = request["client_id"];
            if (id.empty() || clients_by_id_.contains(id)) {
                queue_frame(client, make_json_frame(
                    pubsub::error("client_id is empty or already connected")));
                client.close_after_write = true;
                return true;
            }
            client.id = id;
            client.connected = true;
            clients_by_id_[client.id] = &client;
            return queue_frame(client, make_json_frame({{"type", "ACK"}, {"action", "CONNECT"}}));
        }

        if (type == "SUBSCRIBE" || type == "UNSUBSCRIBE") {
            std::vector<std::string> topics;
            if (!read_topics(request, topics))
                return queue_frame(client, make_json_frame(
                    pubsub::error("topics must be a non-empty array of strings")));
            for (const auto& topic : topics) {
                if (type == "SUBSCRIBE") subscriptions_[topic][client.socket_fd] = &client;
                else if (auto found = subscriptions_.find(topic); found != subscriptions_.end()) {
                    found->second.erase(client.socket_fd);
                    if (found->second.empty()) subscriptions_.erase(found);
                }
            }
            return queue_frame(client, make_json_frame(
                {{"type", "ACK"}, {"action", type}, {"topics", topics}}));
        }

        if (type == "PUBLISH") {
            if (!request.contains("topic") || !request["topic"].is_string() ||
                request["topic"].get_ref<const std::string&>().empty() ||
                !request.contains("payload")) {
                return queue_frame(client, make_json_frame(
                    pubsub::error("PUBLISH needs a non-empty string topic and payload")));
            }
            const std::string& topic = request["topic"].get_ref<const std::string&>();
            const json delivery = {{"type", "MESSAGE"}, {"topic", topic},
                                   {"payload", request["payload"]}, {"from", client.id}};
            publish(topic, make_json_frame(delivery));
            return queue_frame(client, make_json_frame(
                {{"type", "ACK"}, {"action", "PUBLISH"}, {"topic", topic}}));
        }

        if (type == "DISCONNECT") {
            const bool queued = queue_frame(client, make_json_frame(
                {{"type", "ACK"}, {"action", "DISCONNECT"}}));
            client.close_after_write = true;
            return queued;
        }
        return queue_frame(client, make_json_frame(pubsub::error("unknown message type")));
    }

    bool process_binary(Client& client, std::string_view payload) {
        if (!client.connected) return false;
        pubsub::BinaryFrameView publish_frame;
        if (!pubsub::decode_binary_payload(payload, publish_frame) ||
            publish_frame.type != pubsub::BinaryType::Publish) {
            return queue_frame(client,
                make_json_frame(pubsub::error("invalid binary publish frame")));
        }
        publish(publish_frame.topic,
                make_binary_message(publish_frame.topic, client.id, publish_frame.payload));
        return queue_frame(client, make_binary_ack());
    }

    void publish(std::string_view topic, const std::string& frame) {
        const auto found = subscriptions_.find(std::string(topic));
        if (found == subscriptions_.end()) return;
        for (const auto& [fd, client] : found->second) {
            (void)fd;
            queue_frame(*client, frame);
        }
    }

    void remove_client(int fd) {
        const auto found = clients_.find(fd);
        if (found == clients_.end()) return;
        Client& client = *found->second;
        if (!client.id.empty()) clients_by_id_.erase(client.id);
        for (auto topic = subscriptions_.begin(); topic != subscriptions_.end();) {
            topic->second.erase(fd);
            topic = topic->second.empty() ? subscriptions_.erase(topic) : std::next(topic);
        }
        epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, fd, nullptr);
        close(fd);
        clients_.erase(found);
    }

    int listener_ = -1;
    int epoll_fd_ = -1;
    std::unordered_map<int, std::unique_ptr<Client>> clients_;
    std::unordered_map<std::string, Client*> clients_by_id_;
    std::unordered_map<std::string, std::unordered_map<int, Client*>> subscriptions_;
};

}  // namespace

int main(int argc, char* argv[]) {
    std::signal(SIGPIPE, SIG_IGN);
    try {
        const int port = argc > 1 ? std::stoi(argv[1]) : 8080;
        EpollBroker broker(port);
        broker.run();
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
