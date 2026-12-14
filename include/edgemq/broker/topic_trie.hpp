#include <string>
#ifndef TOPIC_TRIE_H
#define TOPIC_TRIE_H

#include <stddef.h>

// trie 只负责树结构和遍历。
// 订阅者链表（subscribers / subscription.node / node_next）由 subscription.cpp 维护；
// 这里只保存链表头，不关心 subscription_t 的内部字段。
struct subscription;

typedef struct topic_node {
    std::string segment; // 本层字符串，如 "sport"、"+"、"#"；root 为空


    struct topic_node *parent;
    struct topic_node *children;  // 子节点链表头（遍历/释放用）
    struct topic_node *sibling;   // 同级下一个节点
    struct topic_node *hash_next; // 全局边哈希桶内链

    struct topic_node *plus;       // 缓存的 '+' 子节点
    struct topic_node *hash_child; // 缓存的 '#' 子节点

    struct subscription *subscribers; // 订阅了“root 到本节点”这条路径的会话
} topic_node_t;

// 匹配到节点时，把该节点的订阅者链表交给 callback。
// 返回本次成功投递的数量，供上层累加。
typedef int (*topic_match_cb_t)(struct subscription *subs, void *ctx);

inline constexpr size_t edgeBucketCount = 16384;
class TopicTrie {
    topic_node_t root_{};
    topic_node_t *edges_[edgeBucketCount]{};
    topic_node_t *edge_find(topic_node_t *parent, const char *segment, size_t len);
    void edge_add(topic_node_t *n);
    void edge_remove(topic_node_t *n);
    topic_node_t *node_create(topic_node_t *parent, const char *segment, size_t len);
    void rollback_new_chain(topic_node_t *first);
    int trie_match_deliver(topic_node_t *node, const char *cursor, size_t remaining, int has_level, topic_match_cb_t cb, void *ctx);
public:
    TopicTrie() = default;
    TopicTrie(const TopicTrie&) = delete;
    TopicTrie& operator=(const TopicTrie&) = delete;
    ~TopicTrie() { topic_trie_init(); }
    void topic_trie_init(void);
    void topic_trie_prune(topic_node_t *node);
    topic_node_t *topic_trie_find(const char *filter);
    topic_node_t *topic_trie_find_or_create(const char *filter);
    int topic_trie_match(const char *topic, size_t topic_len, topic_match_cb_t cb, void *ctx);
};
#endif
