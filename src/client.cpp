#include <arpa/inet.h>
#include <atomic>
#include <csignal>
#include <iostream>
#include <netinet/in.h>
#include <sstream>
#include <string>
#include <thread>
#include <unistd.h>

#include "pubsub_protocol.hpp"

using pubsub::json;

int main(int argc, char* argv[]) {
    if (argc < 2) {
        std::cerr << "Usage: " << argv[0] << " <client-id> [host] [port]\n";
        return 1;
    }
    const std::string client_id = argv[1];
    const std::string host = argc > 2 ? argv[2] : "127.0.0.1";
    const int port = argc > 3 ? std::stoi(argv[3]) : 8080;
    std::signal(SIGPIPE, SIG_IGN);
    const int socket_fd = socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in server{};
    server.sin_family = AF_INET;
    server.sin_port = htons(port);
    if (inet_pton(AF_INET, host.c_str(), &server.sin_addr) != 1 ||
        connect(socket_fd, reinterpret_cast<sockaddr*>(&server), sizeof(server)) < 0) {
        perror("connect"); close(socket_fd); return 1;
    }
    if (!pubsub::send_json(socket_fd, {{"type", "CONNECT"}, {"client_id", client_id}})) return 1;

    std::atomic<bool> running{true};
    std::thread receiver([&] {
        pubsub::WireFrame frame;
        while (pubsub::receive_frame(socket_fd, frame)) {
            if (frame.binary) {
                pubsub::BinaryFrameView message;
                if (!pubsub::decode_binary_frame(frame, message)) break;
                if (message.type == pubsub::BinaryType::Message) {
                    std::cout << "<- MESSAGE topic=" << message.topic << " from=" << message.sender
                              << " payload=" << message.payload << '\n';
                } else if (message.type == pubsub::BinaryType::PublishAck) {
                    std::cout << "<- PUBLISH ACK\n";
                }
            } else {
                json message;
                if (!pubsub::parse_json_frame(frame, message)) break;
                std::cout << "<- " << message.dump() << '\n';
            }
        }
        running = false;
    });

    std::cout << "Commands: sub <topic...>, unsub <topic...>, pub <topic> <JSON>, quit\n";
    std::string line;
    while (running && std::getline(std::cin, line)) {
        std::istringstream input(line);
        std::string command;
        input >> command;
        json request;
        if (command == "sub" || command == "unsub") {
            std::vector<std::string> topics;
            for (std::string topic; input >> topic;) topics.push_back(topic);
            request = {{"type", command == "sub" ? "SUBSCRIBE" : "UNSUBSCRIBE"}, {"topics", topics}};
        } else if (command == "pub") {
            std::string topic, payload;
            input >> topic;
            std::getline(input >> std::ws, payload);
            try { request = {{"type", "PUBLISH"}, {"topic", topic}, {"payload", json::parse(payload)}}; }
            catch (const json::parse_error&) { std::cerr << "payload must be valid JSON\n"; continue; }
        } else if (command == "quit") {
            request = {{"type", "DISCONNECT"}};
            pubsub::send_json(socket_fd, request);
            break;
        } else {
            std::cerr << "Unknown command\n";
            continue;
        }
        if (!pubsub::send_json(socket_fd, request)) break;
    }
    shutdown(socket_fd, SHUT_RDWR);
    close(socket_fd);
    receiver.join();
}
