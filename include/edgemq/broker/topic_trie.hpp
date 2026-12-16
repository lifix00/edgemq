#pragma once
#include <string>

#include <stddef.h>

namespace edgemq {

// trie 只负责树结构和遍历。
// 订阅者链表（subscribers / subscription.node / node_next）由 subscription.cpp 维护；
// 这里只保存链表头，不关心 Subscription 的内部字段。
struct Subscription;

struct TopicNode {
    std::string segment; // 本层字符串，如 "sport"、"+"、"#"；root 为空

    TopicNode *parent;
    TopicNode *children; // 子节点链表头（遍历/释放用）
    TopicNode *sibling; // 同级下一个节点
    TopicNode *hash_next; // 全局边哈希桶内链

    TopicNode *plus; // 缓存的 '+' 子节点
    TopicNode *hash_child; // 缓存的 '#' 子节点

    Subscription *subscribers; // 订阅了“root 到本节点”这条路径的会话
};

// 匹配到节点时，把该节点的订阅者链表交给 callback。
// 返回本次成功投递的数量，供上层累加。
using TopicMatchCallback = int (*)(Subscription *subs, void *ctx);

inline constexpr size_t edgeBucketCount = 16384;
class TopicTrie {
    TopicNode root_{};
    TopicNode *edges_[edgeBucketCount]{};
    TopicNode *edge_find(TopicNode *parent, const char *segment, size_t len);
    void edge_add(TopicNode *n);
    void edge_remove(TopicNode *n);
    TopicNode *node_create(TopicNode *parent, const char *segment, size_t len);
    void rollback_new_chain(TopicNode *first);
    int trie_match_deliver(TopicNode *node, const char *cursor, size_t remaining, int has_level,
                           TopicMatchCallback cb, void *ctx);

  public:
    TopicTrie() = default;
    TopicTrie(const TopicTrie &) = delete;
    TopicTrie &operator=(const TopicTrie &) = delete;
    ~TopicTrie() { topic_trie_init(); }
    void topic_trie_init(void);
    void topic_trie_prune(TopicNode *node);
    TopicNode *topic_trie_find(const char *filter);
    TopicNode *topic_trie_find_or_create(const char *filter);
    int topic_trie_match(const char *topic, size_t topic_len, TopicMatchCallback cb, void *ctx);
};

} // namespace edgemq
