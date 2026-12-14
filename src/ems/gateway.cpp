#include "edgemq/ems/gateway.hpp"
#include "edgemq/broker/codec.hpp"
#include <array>
#include <chrono>
#include <sstream>
#include <stdexcept>
#include <vector>
#include <unistd.h>
#include <cerrno>

namespace ems {
namespace {
using Bytes = std::vector<uint8_t>;
void writeAll(int fd, std::span<const uint8_t> bytes) {
    while (!bytes.empty()) {
        auto n = write(fd, bytes.data(), bytes.size());
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) throw std::runtime_error("write failed");
        bytes = bytes.subspan(n);
    }
}
template<size_t N>
std::array<uint8_t, N> readAll(int fd) {
    std::array<uint8_t, N> result{};
    for (size_t offset = 0; offset < N;) {
        auto n = read(fd, result.data() + offset, N - offset);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) throw std::runtime_error("timeout or incomplete response");
        offset += n;
    }
    return result;
}
void appendString(Bytes& out, std::string_view value) {
    out.push_back(static_cast<uint8_t>(value.size() >> 8));
    out.push_back(static_cast<uint8_t>(value.size()));
    out.insert(out.end(), value.begin(), value.end());
}
void packet(int fd, uint8_t first, const Bytes& body) {
    auto header = edgemq::codec::encode(first, body.size()).value();
    writeAll(fd, {header.bytes.data(), header.size});
    writeAll(fd, body);
}
}

Sample decode(std::span<const uint8_t> f, uint16_t transaction) {
    auto word = [&](size_t i) { return (f[i] << 8) | f[i + 1]; };
    if (f.size() != 23 || word(0) != transaction || word(2) || word(4) != 17 ||
        f[6] != 1 || f[7] != 3 || f[8] != 14)
        throw std::runtime_error("invalid Modbus response");
    if (word(15) > 1000 || word(17) > 1000)
        throw std::runtime_error("SOC/SOH out of range");
    return {word(9)/10., static_cast<int16_t>(word(11))/10.,
            static_cast<int16_t>(word(13))/10., word(15)/10., word(17)/10.,
            static_cast<int16_t>(word(19))/10., word(21)/100.};
}

Sample acquire(int fd, uint16_t transaction) {
    const uint8_t request[]{static_cast<uint8_t>(transaction >> 8),
        static_cast<uint8_t>(transaction), 0,0,0,6,1,3,0,0,0,7};
    writeAll(fd, request);
    auto prefix = readAll<9>(fd);
    if (prefix[7] == 0x83) throw std::runtime_error("Modbus exception " + std::to_string(prefix[8]));
    if (prefix[8] != 14) throw std::runtime_error("unexpected register count");
    auto body = readAll<14>(fd);
    Bytes frame(prefix.begin(), prefix.end());
    frame.insert(frame.end(), body.begin(), body.end());
    return decode(frame, transaction);
}

std::string Sample::json() const {
    using namespace std::chrono;
    auto ms = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
    std::ostringstream out;
    out << R"({"ts_ms":)" << ms << R"(,"voltage":)" << voltage
        << R"(,"current":)" << current << R"(,"temperature":)" << temperature
        << R"(,"soc":)" << soc << R"(,"soh":)" << soh << R"(,"power":)" << power
        << R"(,"frequency":)" << frequency << '}';
    return out.str();
}

void publish(int fd, const Sample& sample) {
    Bytes connect{0,4,'M','Q','T','T',4,2,0,30};
    appendString(connect, "edgemq-station01");
    packet(fd, 0x10, connect);
    if (readAll<4>(fd) != std::array<uint8_t,4>{0x20,2,0,0})
        throw std::runtime_error("MQTT connection refused");
    auto send = [&](uint8_t id, std::string_view suffix, std::string_view payload) {
        Bytes body;
        appendString(body, "ems/station01/" + std::string(suffix));
        body.insert(body.end(), {0,id});
        body.insert(body.end(), payload.begin(), payload.end());
        packet(fd, 0x33, body); // QoS 1, retained
        if (readAll<4>(fd) != std::array<uint8_t,4>{0x40,2,0,id})
            throw std::runtime_error("missing PUBACK");
    };
    send(1, "telemetry", sample.json());
    send(2, "alarm", sample.temperature >= 55 ? "high_temperature" : "normal");
    packet(fd, 0xe0, {});
}
}
