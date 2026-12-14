#include "edgemq/ems/gateway.hpp"
#include "edgemq/net/socket.hpp"
#include <arpa/inet.h>
#include <csignal>
#include <iostream>
#include <thread>
#include <charconv>
#include <stdexcept>
#include <poll.h>

namespace {
int port(std::string_view value) {
    int n{};
    auto end = value.data() + value.size();
    auto result = std::from_chars(value.data(), end, n);
    if (result.ec != std::errc{} || result.ptr != end || n < 1 || n > 65535)
        throw std::invalid_argument("invalid port");
    return n;
}
edgemq::Socket dial(const char *ip, int port) {
    auto socket = edgemq::Socket::createTcp();
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, ip, &addr.sin_addr) != 1)
        throw std::invalid_argument("expected IPv4 address");
    socket.setNonBlocking(true);
    int fd = socket.fd();
    if (connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        pollfd p{fd, POLLOUT, 0};
        int error{};
        socklen_t len = sizeof(error);
        if (errno != EINPROGRESS || poll(&p, 1, 3000) != 1 ||
            getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &len) || error)
            throw std::runtime_error(std::string("cannot connect to ") + ip + ":" + std::to_string(port));
    }
    socket.setNonBlocking(false);
    timeval timeout{3,0};
    for (int option : {SO_RCVTIMEO, SO_SNDTIMEO})
        if (setsockopt(fd, SOL_SOCKET, option, &timeout, sizeof(timeout)))
            throw std::runtime_error("cannot set timeout");
    return socket;
}
}
int main(int argc, char **argv) try {
    if (argc < 5 || argc > 6 || (argc == 6 && std::string_view(argv[5]) != "--once")) {
        std::cerr << "Usage: ems-gateway MODBUS_IP PORT MQTT_IP PORT [--once]\n";
        return 2;
    }
    signal(SIGPIPE, SIG_IGN);
    const int devicePort = port(argv[2]), brokerPort = port(argv[4]);
    uint16_t transaction = 0;
    for (;;) {
        try {
            auto device = dial(argv[1], devicePort);
            auto sample = ems::acquire(device.fd(), ++transaction);
            auto broker = dial(argv[3], brokerPort);
            ems::publish(broker.fd(), sample);
            std::cout << "PUBACK, SOC=" << sample.soc << "% T=" << sample.temperature << " C\n" << std::flush;
            if (argc == 6) return 0;
        } catch (const std::runtime_error& e) {
            if (argc == 6) throw;
            std::cerr << e.what() << '\n';
        }
        std::this_thread::sleep_for(std::chrono::seconds(2));
    }
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}
