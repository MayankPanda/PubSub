#include <algorithm>
#include <arpa/inet.h>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <netinet/in.h>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include "pubsub_protocol.hpp"

using Clock = std::chrono::steady_clock;
using pubsub::json;

namespace {

struct Config {
    std::string host = "127.0.0.1";
    int port = 8080;
    std::size_t messages = 10000;
    std::size_t warmup = 1000;
    std::size_t payload_size = 64;
    std::size_t concurrent_pairs = 4;
    std::string scenario = "all";
    std::string data_plane = "binary";
};

[[noreturn]] void fail(const std::string& message) {
    std::cerr << "benchmark: " << message << '\n';
    std::exit(1);
}

std::size_t parse_size(const char* value, std::string_view option) {
    try {
        return std::stoull(value);
    } catch (...) {
        fail("invalid value for " + std::string(option));
    }
}

Config parse_args(int argc, char** argv) {
    Config config;
    for (int i = 1; i < argc; ++i) {
        const std::string_view option = argv[i];
        if (option == "--help") {
            std::cout << "Usage: pubsub_benchmark [--host HOST] [--port PORT] "
                         "[--messages N] [--warmup N] [--payload-size BYTES] "
                         "[--concurrent-pairs N] "
                         "[--scenario all|latency|throughput|concurrent] "
                         "[--data-plane json|binary]\n";
            std::exit(0);
        }
        if (i + 1 >= argc) fail("missing value for " + std::string(option));
        const char* value = argv[++i];
        if (option == "--host") config.host = value;
        else if (option == "--port") config.port = static_cast<int>(parse_size(value, option));
        else if (option == "--messages") config.messages = parse_size(value, option);
        else if (option == "--warmup") config.warmup = parse_size(value, option);
        else if (option == "--payload-size") config.payload_size = parse_size(value, option);
        else if (option == "--concurrent-pairs") config.concurrent_pairs = parse_size(value, option);
        else if (option == "--scenario") config.scenario = value;
        else if (option == "--data-plane") config.data_plane = value;
        else fail("unknown option " + std::string(option));
    }
    if (config.messages == 0) fail("--messages must be greater than zero");
    if (config.concurrent_pairs == 0) fail("--concurrent-pairs must be greater than zero");
    if (config.scenario != "all" && config.scenario != "latency" &&
        config.scenario != "throughput" && config.scenario != "concurrent") {
        fail("--scenario must be all, latency, throughput, or concurrent");
    }
    if (config.data_plane != "json" && config.data_plane != "binary")
        fail("--data-plane must be json or binary");
    return config;
}

class Connection {
public:
    Connection(const Config& config, const std::string& id) {
        fd_ = socket(AF_INET, SOCK_STREAM, 0);
        if (fd_ < 0) fail("socket failed");

        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_port = htons(config.port);
        if (inet_pton(AF_INET, config.host.c_str(), &address.sin_addr) != 1 ||
            connect(fd_, reinterpret_cast<sockaddr*>(&address), sizeof(address)) < 0) {
            fail("could not connect to " + config.host + ':' + std::to_string(config.port));
        }
        send({{"type", "CONNECT"}, {"client_id", id}});
        expect("ACK");
    }

    ~Connection() {
        if (fd_ >= 0) close(fd_);
    }

    Connection(const Connection&) = delete;
    Connection& operator=(const Connection&) = delete;

    void send(const json& message) {
        if (!pubsub::send_json(fd_, message)) fail("send failed");
    }

    json receive() {
        json message;
        if (!pubsub::receive_json(fd_, message)) fail("receive failed");
        return message;
    }

    void expect(std::string_view type) {
        const json message = receive();
        if (message.value("type", "") != type) fail("unexpected server response: " + message.dump());
    }

    void send_binary_publish(std::string_view topic, std::string_view payload) {
        if (!pubsub::send_binary_publish(fd_, topic, payload)) fail("binary send failed");
    }

    void expect_binary(pubsub::BinaryType type) {
        pubsub::WireFrame frame;
        pubsub::BinaryFrameView decoded;
        if (!pubsub::receive_frame(fd_, frame) ||
            !pubsub::decode_binary_frame(frame, decoded) || decoded.type != type) {
            fail("unexpected binary server response");
        }
    }

private:
    int fd_ = -1;
};

void send_publish(Connection& publisher, const Config& config, std::string_view topic,
                  std::string_view payload, const json& json_publish) {
    if (config.data_plane == "binary") publisher.send_binary_publish(topic, payload);
    else publisher.send(json_publish);
}

void expect_delivery(Connection& subscriber, const Config& config) {
    if (config.data_plane == "binary") subscriber.expect_binary(pubsub::BinaryType::Message);
    else subscriber.expect("MESSAGE");
}

void expect_publish_ack(Connection& publisher, const Config& config) {
    if (config.data_plane == "binary") publisher.expect_binary(pubsub::BinaryType::PublishAck);
    else publisher.expect("ACK");
}

double percentile(const std::vector<double>& sorted, double fraction) {
    const auto index = static_cast<std::size_t>(
        std::ceil(fraction * static_cast<double>(sorted.size())) - 1.0);
    return sorted[std::min(index, sorted.size() - 1)];
}

json run_latency(const Config& config) {
    const std::string run_id = std::to_string(getpid());
    Connection subscriber(config, "bench-latency-sub-" + run_id);
    Connection publisher(config, "bench-latency-pub-" + run_id);
    subscriber.send({{"type", "SUBSCRIBE"}, {"topics", {"benchmark-latency"}}});
    subscriber.expect("ACK");

    const std::string bytes(config.payload_size, 'x');
    std::vector<double> samples;
    samples.reserve(config.messages);
    const std::size_t total = config.warmup + config.messages;
    for (std::size_t sequence = 0; sequence < total; ++sequence) {
        const json publish = {{"type", "PUBLISH"},
                              {"topic", "benchmark-latency"},
                              {"payload", bytes}};
        const auto start = Clock::now();
        send_publish(publisher, config, "benchmark-latency", bytes, publish);
        expect_delivery(subscriber, config);
        const auto finish = Clock::now();
        expect_publish_ack(publisher, config);
        if (sequence >= config.warmup) {
            samples.push_back(std::chrono::duration<double, std::micro>(finish - start).count());
        }
    }

    std::sort(samples.begin(), samples.end());
    return {{"samples", samples.size()},
            {"p50_us", percentile(samples, 0.50)},
            {"p90_us", percentile(samples, 0.90)},
            {"p99_us", percentile(samples, 0.99)},
            {"p999_us", percentile(samples, 0.999)},
            {"max_us", samples.back()}};
}

json run_throughput(const Config& config) {
    const std::string run_id = std::to_string(getpid());
    Connection subscriber(config, "bench-throughput-sub-" + run_id);
    Connection publisher(config, "bench-throughput-pub-" + run_id);
    subscriber.send({{"type", "SUBSCRIBE"}, {"topics", {"benchmark-throughput"}}});
    subscriber.expect("ACK");

    const std::string bytes(config.payload_size, 'x');
    const json publish = {{"type", "PUBLISH"},
                          {"topic", "benchmark-throughput"},
                          {"payload", bytes}};
    std::atomic<bool> start{false};
    std::thread ack_reader([&] {
        while (!start.load(std::memory_order_acquire)) std::this_thread::yield();
        for (std::size_t i = 0; i < config.messages; ++i) expect_publish_ack(publisher, config);
    });
    std::thread message_reader([&] {
        while (!start.load(std::memory_order_acquire)) std::this_thread::yield();
        for (std::size_t i = 0; i < config.messages; ++i) expect_delivery(subscriber, config);
    });

    const auto begin = Clock::now();
    start.store(true, std::memory_order_release);
    for (std::size_t i = 0; i < config.messages; ++i)
        send_publish(publisher, config, "benchmark-throughput", bytes, publish);
    ack_reader.join();
    message_reader.join();
    const auto end = Clock::now();
    const double seconds = std::chrono::duration<double>(end - begin).count();
    return {{"messages", config.messages},
            {"seconds", seconds},
            {"messages_per_second", static_cast<double>(config.messages) / seconds}};
}

json run_concurrent_latency(const Config& config) {
    const std::string run_id = std::to_string(getpid());
    const std::string bytes(config.payload_size, 'x');
    std::vector<std::vector<double>> worker_samples(config.concurrent_pairs);
    std::vector<std::thread> workers;
    workers.reserve(config.concurrent_pairs);
    std::barrier ready(static_cast<std::ptrdiff_t>(config.concurrent_pairs + 1));

    for (std::size_t worker = 0; worker < config.concurrent_pairs; ++worker) {
        workers.emplace_back([&, worker] {
            const std::string suffix = run_id + '-' + std::to_string(worker);
            const std::string topic = "benchmark-concurrent-" + suffix;
            Connection subscriber(config, "bench-concurrent-sub-" + suffix);
            Connection publisher(config, "bench-concurrent-pub-" + suffix);
            subscriber.send({{"type", "SUBSCRIBE"}, {"topics", {topic}}});
            subscriber.expect("ACK");

            const json publish = {{"type", "PUBLISH"},
                                  {"topic", topic},
                                  {"payload", bytes}};
            for (std::size_t i = 0; i < config.warmup; ++i) {
                send_publish(publisher, config, topic, bytes, publish);
                expect_delivery(subscriber, config);
                expect_publish_ack(publisher, config);
            }

            auto& samples = worker_samples[worker];
            samples.reserve(config.messages);
            ready.arrive_and_wait();
            for (std::size_t i = 0; i < config.messages; ++i) {
                const auto start = Clock::now();
                send_publish(publisher, config, topic, bytes, publish);
                expect_delivery(subscriber, config);
                const auto finish = Clock::now();
                expect_publish_ack(publisher, config);
                samples.push_back(
                    std::chrono::duration<double, std::micro>(finish - start).count());
            }
        });
    }

    ready.arrive_and_wait();
    const auto begin = Clock::now();
    for (auto& worker : workers) worker.join();
    const auto end = Clock::now();

    std::vector<double> samples;
    samples.reserve(config.concurrent_pairs * config.messages);
    for (auto& worker : worker_samples) {
        samples.insert(samples.end(), worker.begin(), worker.end());
    }
    std::sort(samples.begin(), samples.end());
    const double seconds = std::chrono::duration<double>(end - begin).count();
    return {{"publisher_subscriber_pairs", config.concurrent_pairs},
            {"samples", samples.size()},
            {"messages_per_second", static_cast<double>(samples.size()) / seconds},
            {"p50_us", percentile(samples, 0.50)},
            {"p90_us", percentile(samples, 0.90)},
            {"p99_us", percentile(samples, 0.99)},
            {"p999_us", percentile(samples, 0.999)},
            {"max_us", samples.back()}};
}

}  // namespace

int main(int argc, char** argv) {
    const Config config = parse_args(argc, argv);
    json result = {{"configuration", {{"host", config.host},
                                         {"port", config.port},
                                         {"messages", config.messages},
                                         {"warmup", config.warmup},
                                         {"payload_size", config.payload_size},
                                         {"concurrent_pairs", config.concurrent_pairs},
                                         {"scenario", config.scenario},
                                         {"data_plane", config.data_plane}}}};
    if (config.scenario == "all" || config.scenario == "latency")
        result["latency"] = run_latency(config);
    if (config.scenario == "all" || config.scenario == "throughput")
        result["throughput"] = run_throughput(config);
    if (config.scenario == "all" || config.scenario == "concurrent")
        result["concurrent_latency"] = run_concurrent_latency(config);
    std::cout << std::setw(2) << result << '\n';
}
