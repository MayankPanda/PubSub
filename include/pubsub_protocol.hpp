#pragma once

#include <arpa/inet.h>
#include <array>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <sys/uio.h>

#include <nlohmann/json.hpp>

namespace pubsub {

using json = nlohmann::json;

// TCP is a byte stream, so every JSON object is preceded by its 32-bit size.
// Keeping the wire format independent of C++ structs avoids padding and enum
// size differences between compilers or machines.
constexpr std::uint32_t kMaxFrameSize = 1024 * 1024;
constexpr std::uint32_t kBinaryFrameFlag = 0x80000000U;

enum class BinaryType : std::uint8_t {
    Publish = 1,
    Message = 2,
    PublishAck = 3,
};

struct WireFrame {
    bool binary = false;
    std::string payload;
};

struct BinaryFrameView {
    BinaryType type{};
    std::string_view topic;
    std::string_view sender;
    std::string_view payload;
};

inline bool send_all(int socket_fd, const void* data, std::size_t length) {
    const auto* bytes = static_cast<const char*>(data);
    while (length > 0) {
        const ssize_t sent = send(socket_fd, bytes, length, MSG_NOSIGNAL);
        if (sent <= 0) return false;
        bytes += sent;
        length -= static_cast<std::size_t>(sent);
    }
    return true;
}

inline bool receive_all(int socket_fd, void* data, std::size_t length) {
    auto* bytes = static_cast<char*>(data);
    while (length > 0) {
        const ssize_t received = recv(socket_fd, bytes, length, 0);
        if (received <= 0) return false;
        bytes += received;
        length -= static_cast<std::size_t>(received);
    }
    return true;
}

inline bool send_parts(int socket_fd, iovec* parts, std::size_t part_count) {
    std::size_t part = 0;
    while (part < part_count) {
        msghdr frame{};
        frame.msg_iov = parts + part;
        frame.msg_iovlen = part_count - part;
        const ssize_t sent = sendmsg(socket_fd, &frame, MSG_NOSIGNAL);
        if (sent <= 0) return false;

        std::size_t consumed = static_cast<std::size_t>(sent);
        while (part < part_count && consumed >= parts[part].iov_len) {
            consumed -= parts[part].iov_len;
            ++part;
        }
        if (part < part_count && consumed > 0) {
            parts[part].iov_base = static_cast<char*>(parts[part].iov_base) + consumed;
            parts[part].iov_len -= consumed;
        }
    }
    return true;
}

inline bool send_json(int socket_fd, const json& message) {
    const std::string payload = message.dump();
    if (payload.empty() || payload.size() > kMaxFrameSize) return false;

    const std::uint32_t network_size = htonl(static_cast<std::uint32_t>(payload.size()));
    iovec parts[2] = {
        {const_cast<std::uint32_t*>(&network_size), sizeof(network_size)},
        {const_cast<char*>(payload.data()), payload.size()},
    };
    return send_parts(socket_fd, parts, 2);
}

inline bool receive_frame(int socket_fd, WireFrame& frame) {
    std::uint32_t network_size = 0;
    if (!receive_all(socket_fd, &network_size, sizeof(network_size))) return false;

    const std::uint32_t tagged_size = ntohl(network_size);
    frame.binary = (tagged_size & kBinaryFrameFlag) != 0;
    const std::uint32_t size = tagged_size & ~kBinaryFrameFlag;
    if (size == 0 || size > kMaxFrameSize) return false;

    frame.payload.resize(size);
    return receive_all(socket_fd, frame.payload.data(), frame.payload.size());
}

inline bool parse_json_frame(const WireFrame& frame, json& message) {
    if (frame.binary) return false;
    try {
        message = json::parse(frame.payload);
        return message.is_object();
    } catch (const json::parse_error&) {
        return false;
    }
}

inline bool receive_json(int socket_fd, json& message) {
    WireFrame frame;
    return receive_frame(socket_fd, frame) && parse_json_frame(frame, message);
}

inline bool send_binary_publish(int socket_fd, std::string_view topic,
                                std::string_view payload) {
    if (topic.empty() || topic.size() > UINT16_MAX) return false;
    const std::size_t body_size = 3 + topic.size() + payload.size();
    if (body_size > kMaxFrameSize) return false;

    const std::uint32_t network_size =
        htonl(kBinaryFrameFlag | static_cast<std::uint32_t>(body_size));
    std::array<unsigned char, 3> header{static_cast<unsigned char>(BinaryType::Publish)};
    const std::uint16_t topic_size = htons(static_cast<std::uint16_t>(topic.size()));
    std::memcpy(header.data() + 1, &topic_size, sizeof(topic_size));
    iovec parts[4] = {
        {const_cast<std::uint32_t*>(&network_size), sizeof(network_size)},
        {header.data(), header.size()},
        {const_cast<char*>(topic.data()), topic.size()},
        {const_cast<char*>(payload.data()), payload.size()},
    };
    return send_parts(socket_fd, parts, 4);
}

inline bool send_binary_message(int socket_fd, std::string_view topic,
                                std::string_view sender, std::string_view payload) {
    if (topic.empty() || topic.size() > UINT16_MAX || sender.size() > UINT16_MAX) return false;
    const std::size_t body_size = 5 + topic.size() + sender.size() + payload.size();
    if (body_size > kMaxFrameSize) return false;

    const std::uint32_t network_size =
        htonl(kBinaryFrameFlag | static_cast<std::uint32_t>(body_size));
    std::array<unsigned char, 5> header{static_cast<unsigned char>(BinaryType::Message)};
    const std::uint16_t topic_size = htons(static_cast<std::uint16_t>(topic.size()));
    const std::uint16_t sender_size = htons(static_cast<std::uint16_t>(sender.size()));
    std::memcpy(header.data() + 1, &topic_size, sizeof(topic_size));
    std::memcpy(header.data() + 3, &sender_size, sizeof(sender_size));
    iovec parts[5] = {
        {const_cast<std::uint32_t*>(&network_size), sizeof(network_size)},
        {header.data(), header.size()},
        {const_cast<char*>(topic.data()), topic.size()},
        {const_cast<char*>(sender.data()), sender.size()},
        {const_cast<char*>(payload.data()), payload.size()},
    };
    return send_parts(socket_fd, parts, 5);
}

inline bool send_binary_ack(int socket_fd) {
    const std::uint32_t network_size = htonl(kBinaryFrameFlag | 1U);
    unsigned char type = static_cast<unsigned char>(BinaryType::PublishAck);
    iovec parts[2] = {
        {const_cast<std::uint32_t*>(&network_size), sizeof(network_size)},
        {&type, sizeof(type)},
    };
    return send_parts(socket_fd, parts, 2);
}

inline bool decode_binary_payload(std::string_view payload, BinaryFrameView& decoded) {
    if (payload.empty()) return false;
    const auto* bytes = reinterpret_cast<const unsigned char*>(payload.data());
    decoded = {};
    decoded.type = static_cast<BinaryType>(bytes[0]);
    if (decoded.type == BinaryType::PublishAck) return payload.size() == 1;

    if (decoded.type == BinaryType::Publish) {
        if (payload.size() < 3) return false;
        std::uint16_t network_topic_size = 0;
        std::memcpy(&network_topic_size, bytes + 1, sizeof(network_topic_size));
        const std::size_t topic_size = ntohs(network_topic_size);
        if (topic_size == 0 || 3 + topic_size > payload.size()) return false;
        decoded.topic = payload.substr(3, topic_size);
        decoded.payload = payload.substr(3 + topic_size);
        return true;
    }

    if (decoded.type == BinaryType::Message) {
        if (payload.size() < 5) return false;
        std::uint16_t network_topic_size = 0;
        std::uint16_t network_sender_size = 0;
        std::memcpy(&network_topic_size, bytes + 1, sizeof(network_topic_size));
        std::memcpy(&network_sender_size, bytes + 3, sizeof(network_sender_size));
        const std::size_t topic_size = ntohs(network_topic_size);
        const std::size_t sender_size = ntohs(network_sender_size);
        if (topic_size == 0 || 5 + topic_size + sender_size > payload.size()) return false;
        decoded.topic = payload.substr(5, topic_size);
        decoded.sender = payload.substr(5 + topic_size, sender_size);
        decoded.payload = payload.substr(5 + topic_size + sender_size);
        return true;
    }
    return false;
}

inline bool decode_binary_frame(const WireFrame& frame, BinaryFrameView& decoded) {
    return frame.binary && decode_binary_payload(frame.payload, decoded);
}

inline json error(const std::string& reason) {
    return {{"type", "ERROR"}, {"message", reason}};
}

}  // namespace pubsub
