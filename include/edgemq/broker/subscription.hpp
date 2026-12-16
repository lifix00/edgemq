#pragma once

#include "edgemq/broker/session.hpp"
#include <cstddef>
#include <span>
#include <string_view>

namespace edgemq {

inline constexpr std::size_t MaxFilterLen = 256;

struct TopicNode;

// 一条订阅 = (session, filter, qos)。
// 同时挂在三个链表上，避免为不同操作做全表扫描：
//   - next/prev：全局遍历（调试、统计）
//   - node_next：同一 trie 节点上的订阅者
//   - session_next/session_prev：同一会话的订阅（断连清理、持久化）
struct Subscription {
    char topic_filter[MaxFilterLen]{};
    Session *session{};
    QoS qos{};
    TopicNode *node{}; // 所属 trie 节点，删除时无需重新查找路径

    Subscription *next{};
    Subscription *prev{};
    Subscription *node_next{};
    Subscription *session_next{};
    Subscription *session_prev{};
};

// 初始化 trie，进程启动时调用一次
void subscription_init();

// 添加订阅（幂等）。filter 合法性由调用方检查
// 返回 0：成功，-1 内存不足/超过上限
int subscription_add(Session *s, std::string_view filter, QoS qos);

// 移除某个会话的所有订阅（会话销毁时调用）
void subscription_remove_all(Session *s);

// 移除某个会话的某个 filter（UNSUBSCRIBE 用）
// 返回 1：找到并移除，0 表示没找到
int subscription_remove(Session *s, std::string_view filter);

// 把一条消息投递给单个会话。
// 在线直接发送；离线且 clean_session=0 的会话在 QoS1/QoS2 时入队。
// 返回 1 成功，0 丢弃/失败
int subscription_deliver_to_session(Session *sess, std::string_view topic,
                                    std::span<const std::uint8_t> payload, QoS qos, bool retain);

// 把一条消息分发给所有匹配的订阅者。
// 返回成功投递（含入队）的订阅者数量
int subscription_deliver(std::string_view topic, std::span<const std::uint8_t> payload, QoS qos,
                         bool retain);

// ==== 工具函数 ====

// 主题匹配（filter 与 topic 都按长度处理，不依赖 NUL 结尾）
bool topic_matches(std::string_view filter, std::string_view topic);

// filter 合法性检查（订阅的时候调用）
bool topic_filter_valid(std::string_view filter);

// 获取订阅总数（调试/指标用）
int subscription_count();

// 遍历全部订阅（调试用）
Subscription *subscription_first();
Subscription *subscription_next(Subscription *s);

// 按会话遍历订阅（持久化用）
Subscription *subscription_session_first(Session *s);
Subscription *subscription_session_next(Subscription *s);

} // namespace edgemq
