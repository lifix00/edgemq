#include "edgemq/broker/mqtt.hpp"
namespace edgemq {
// MQTT UTF-8 字符串：格式合法，且 MQTT 3.1.1 禁止 U+0000（[MQTT-1.5.3-2]）。
bool validMqttUtf8(std::string_view text) noexcept {
    std::size_t i = 0;
    while (i < text.size()) {
        const auto lead = static_cast<unsigned char>(text[i]);
        if (lead == 0x00)
            return false;
        if (lead < 0x80) {
            ++i;
            continue;
        }

        std::size_t len = 0;
        std::uint32_t cp = 0;
        if ((lead & 0xE0) == 0xC0) {
            len = 2;
            cp = lead & 0x1F;
        } else if ((lead & 0xF0) == 0xE0) {
            len = 3;
            cp = lead & 0x0F;
        } else if ((lead & 0xF8) == 0xF0) {
            len = 4;
            cp = lead & 0x07;
        } else {
            return false;
        }
        if (i + len > text.size())
            return false;
        for (std::size_t k = 1; k < len; ++k) {
            const auto cont = static_cast<unsigned char>(text[i + k]);
            if ((cont & 0xC0) != 0x80)
                return false;
            cp = (cp << 6) | (cont & 0x3F);
        }
        // 拒绝超长编码、UTF-16 代理区以及超出 Unicode 范围的值。
        if ((len == 2 && cp < 0x80) || (len == 3 && cp < 0x800) || (len == 4 && cp < 0x10000) ||
            cp > 0x10FFFF || (cp >= 0xD800 && cp <= 0xDFFF))
            return false;
        i += len;
    }
    return true;
}

// ============ 工具：报文内字符串读取 ============
// MQTT 字符串/二进制字段格式：2 字节长度（大端） + 内容。
bool readMqttString(std::span<const std::uint8_t> &body, std::string_view &out) {
    if (body.size() < 2)
        return false;
    const std::size_t len = (static_cast<std::size_t>(body[0]) << 8) | body[1];
    if (body.size() - 2 < len)
        return false;
    const std::string_view value{reinterpret_cast<const char *>(body.data() + 2), len};
    if (!validMqttUtf8(value))
        return false;
    out = value;
    body = body.subspan(2 + len);
    return true;
}

static bool takeBinary(std::span<const std::uint8_t> &body, std::span<const std::uint8_t> &out) {
    if (body.size() < 2)
        return false;
    const std::size_t len = (static_cast<std::size_t>(body[0]) << 8) | body[1];
    if (body.size() - 2 < len)
        return false;
    out = body.subspan(2, len);
    body = body.subspan(2 + len);
    return true;
}

static bool takeU16(std::span<const std::uint8_t> &body, std::uint16_t &out) {
    if (body.size() < 2)
        return false;
    out = static_cast<std::uint16_t>((body[0] << 8) | body[1]);
    body = body.subspan(2);
    return true;
}

// ============ CONNECT 解码 ============
std::optional<ConnectView> decodeConnect(std::span<const std::uint8_t> body) {
    ConnectView out;
    std::string_view proto_name;
    if (!readMqttString(body, proto_name) || proto_name != "MQTT")
        return std::nullopt;

    std::uint8_t proto_level = 0;
    std::uint8_t connect_flags = 0;
    if (body.size() < 2)
        return std::nullopt;
    proto_level = body[0];
    connect_flags = body[1];
    body = body.subspan(2);
    out.proto_level = proto_level;

    // 检验：bit 0 必须为 0（保留位，MQTT 3.1.1 规范要求）
    if (connect_flags & 0x01)
        return std::nullopt;
    out.clean_session = (connect_flags >> 1) & 0x01;
    const bool has_will = (connect_flags >> 2) & 0x01;
    const std::uint8_t will_qos = (connect_flags >> 3) & 0x03;
    const bool will_retain = (connect_flags >> 5) & 0x01;
    out.has_username = (connect_flags >> 7) & 0x01;
    out.has_password = (connect_flags >> 6) & 0x01;

    // 没有 Will 时 Will QoS / Will Retain 必须为 0
    if (!has_will && (will_qos != 0 || will_retain))
        return std::nullopt;
    if (will_qos == 3)
        return std::nullopt; // 保留值，非法
    if (out.has_password && !out.has_username)
        return std::nullopt; // MQTT 3.1.1：没有用户名时不能有密码

    out.has_will = has_will;
    out.will_qos = qosFromWire(will_qos);
    out.will_retain = will_retain;

    if (!takeU16(body, out.keep_alive))
        return std::nullopt;

    if (!readMqttString(body, out.client_id))
        return std::nullopt;

    if (out.has_will) {
        if (!readMqttString(body, out.will_topic) || !takeBinary(body, out.will_payload))
            return std::nullopt;
    }
    if (out.has_username && !readMqttString(body, out.username))
        return std::nullopt;
    if (out.has_password && !takeBinary(body, out.password))
        return std::nullopt;

    // MQTT 3.1.1：CONNECT 载荷必须恰好被上述字段消费完，不能有尾部数据。
    if (!body.empty())
        return std::nullopt;

    return out;
}

// ======== PUBLISH 解码 ========
std::optional<PublishView> decodePublish(std::span<const std::uint8_t> body, std::uint8_t flags) {
    PublishView out;
    out.dup = (flags >> 3) & 0x01;
    const std::uint8_t qos = (flags >> 1) & 0x03;
    out.retain = flags & 0x01;

    // 检查标志
    if (!validQoS(qos))
        return std::nullopt;
    if (qos == 0 && out.dup)
        return std::nullopt; // QoS0 不能带 DUP
    out.qos = qosFromWire(qos);

    if (!readMqttString(body, out.topic))
        return std::nullopt;
    if (out.topic.empty())
        return std::nullopt;
    if (out.topic.find('+') != std::string_view::npos ||
        out.topic.find('#') != std::string_view::npos)
        return std::nullopt; // topic 不能有通配符

    if (qos > 0) {
        if (!takeU16(body, out.packet_id) || out.packet_id == 0)
            return std::nullopt;
    }
    out.payload = body;
    return out;
}

} // namespace edgemq
