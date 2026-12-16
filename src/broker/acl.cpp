#include "edgemq/broker/acl.hpp"
#include "edgemq/broker/subscription.hpp"

#include <ctype.h>
#include <stdio.h>
#include <string.h>

namespace edgemq {

inline constexpr int ACL_MAX_USERS = 64;
inline constexpr int ACL_MAX_RULES = 512;
inline constexpr std::size_t ACL_MAX_NAME = 128;
inline constexpr unsigned ACL_READ = 1u;
inline constexpr unsigned ACL_WRITE = 2u;

typedef struct {
    char name[ACL_MAX_NAME];
} acl_user_t;

typedef struct {
    int user;
    unsigned actions;
    char filter[MaxFilterLen];
} acl_rule_t;

static int g_enabled;
static acl_user_t g_users[ACL_MAX_USERS];
static int g_user_count;
static acl_rule_t g_rules[ACL_MAX_RULES];
static int g_rule_count;

static void acl_reset(void) {
    g_enabled = 0;
    g_user_count = 0;
    g_rule_count = 0;
}

static char *trim(char *s) {
    while (*s && isspace((unsigned char)*s))
        s++;
    char *end = s + strlen(s);
    while (end > s && isspace((unsigned char)end[-1]))
        *--end = '\0';
    return s;
}

static int find_user(const char *name) {
    for (int i = 0; i < g_user_count; i++) {
        if (strcmp(g_users[i].name, name) == 0)
            return i;
    }
    return -1;
}

static int add_user(const char *name) {
    int idx = find_user(name);
    if (idx >= 0)
        return idx;
    if (g_user_count >= ACL_MAX_USERS)
        return -1;
    snprintf(g_users[g_user_count].name, sizeof(g_users[g_user_count].name), "%s", name);
    return g_user_count++;
}

static void acl_load_error(const char *path, int line, const char *msg) {
    fprintf(stderr, "ACL %s:%d: %s\n", path, line, msg);
}

int acl_init(const char *path) {
    acl_reset();
    if (!path || !*path)
        return 0;

    FILE *f = fopen(path, "r");
    if (!f) {
        perror("open ACL file");
        return -1;
    }

    char line[512];
    int current_user = -1;
    int lineno = 0;
    int ok = 1;

    while (ok && fgets(line, sizeof(line), f)) {
        lineno++;
        char *p = trim(line);
        if (!*p || *p == '#')
            continue;

        if (strncmp(p, "user", 4) == 0 && isspace((unsigned char)p[4])) {
            char *name = trim(p + 4);
            if (!*name || strlen(name) >= ACL_MAX_NAME) {
                acl_load_error(path, lineno, "invalid user name");
                ok = 0;
                break;
            }
            current_user = add_user(name);
            if (current_user < 0) {
                acl_load_error(path, lineno, "too many users");
                ok = 0;
            }
            continue;
        }

        if (strncmp(p, "topic", 5) == 0 && isspace((unsigned char)p[5])) {
            if (current_user < 0) {
                acl_load_error(path, lineno, "topic rule before user");
                ok = 0;
                break;
            }

            char *arg = trim(p + 5);
            unsigned actions = ACL_READ | ACL_WRITE;
            char *filter = arg;

            if (strncmp(arg, "readwrite", 9) == 0 &&
                (arg[9] == '\0' || isspace((unsigned char)arg[9]))) {
                if (arg[9] == '\0') {
                    acl_load_error(path, lineno, "missing topic filter");
                    ok = 0;
                    break;
                }
                actions = ACL_READ | ACL_WRITE;
                filter = trim(arg + 9);
            } else if (strncmp(arg, "read", 4) == 0 &&
                       (arg[4] == '\0' || isspace((unsigned char)arg[4]))) {
                if (arg[4] == '\0') {
                    acl_load_error(path, lineno, "missing topic filter");
                    ok = 0;
                    break;
                }
                actions = ACL_READ;
                filter = trim(arg + 4);
            } else if (strncmp(arg, "write", 5) == 0 &&
                       (arg[5] == '\0' || isspace((unsigned char)arg[5]))) {
                if (arg[5] == '\0') {
                    acl_load_error(path, lineno, "missing topic filter");
                    ok = 0;
                    break;
                }
                actions = ACL_WRITE;
                filter = trim(arg + 5);
            }

            if (!*filter || strlen(filter) >= MaxFilterLen || !topic_filter_valid(filter)) {
                acl_load_error(path, lineno, "invalid topic filter");
                ok = 0;
                break;
            }
            if (g_rule_count >= ACL_MAX_RULES) {
                acl_load_error(path, lineno, "too many rules");
                ok = 0;
                break;
            }

            acl_rule_t *r = &g_rules[g_rule_count++];
            r->user = current_user;
            r->actions = actions;
            snprintf(r->filter, sizeof(r->filter), "%s", filter);
            continue;
        }

        acl_load_error(path, lineno, "unknown directive");
        ok = 0;
    }

    if (ok && ferror(f)) {
        perror("read ACL file");
        ok = 0;
    }
    fclose(f);

    if (!ok) {
        acl_reset();
        return -1;
    }
    g_enabled = 1;
    return 0;
}

void acl_cleanup(void) {
    acl_reset();
}

int acl_enabled(void) {
    return g_enabled;
}

// 用它判断“一条 ACL filter 是否覆盖客户端请求的 filter”。
// 例如 rule=sensors/# 覆盖 requested=sensors/+/temp；
// rule=sensors/+ 不覆盖 requested=sensors/+/temp。
static int filter_covers(const char *rule, std::string_view requested) {
    // 空字符串可能是“没有下一层”，也可能是“存在一个空层”（如 "a/" 的第二层）。
    // 用 has_level 区分两者，不能仅凭 std::string_view::empty() 判断。
    struct LevelCursor {
        std::string_view rest;
        bool has_level{true};

        std::string_view level() const {
            if (rest.empty())
                return {};
            const size_t slash = rest.find('/');
            return rest.substr(0, slash == std::string_view::npos ? rest.size() : slash);
        }
        void advance() {
            if (!has_level)
                return;
            const size_t slash = rest.find('/');
            if (slash == std::string_view::npos) {
                rest = {};
                has_level = false;
            } else {
                rest.remove_prefix(slash + 1);
            }
        }
    };

    LevelCursor r{rule};
    LevelCursor q{requested};

    for (;;) {
        if (!r.has_level)
            return !q.has_level;
        const std::string_view r_level = r.level();
        if (r_level == "#")
            return 1; // 合法 filter 中 # 独占最后一层，覆盖剩余全部层
        if (!q.has_level)
            return 0;

        const std::string_view q_level = q.level();
        if (q_level == "#")
            return 0; // 请求了 #，但规则当前不是 #
        if (r_level != "+") {
            if (q_level == "+" || r_level != q_level)
                return 0; // 规则是字面量而请求是 +，或字面量不同
        }

        r.advance();
        q.advance();
    }
}

static int effective_user(const char *username) {
    const char *name = (username && *username) ? username : "anonymous";
    int idx = find_user(name);
    if (idx < 0)
        idx = find_user("*");
    return idx;
}

int acl_check_publish(const char *username, std::string_view topic) {
    if (!g_enabled)
        return 1;
    if (topic.empty())
        return 0;

    int user = effective_user(username);
    if (user < 0)
        return 0;

    for (int i = 0; i < g_rule_count; i++) {
        acl_rule_t *r = &g_rules[i];
        if (r->user == user && (r->actions & ACL_WRITE) && topic_matches(r->filter, topic))
            return 1;
    }
    return 0;
}

int acl_check_subscribe(const char *username, std::string_view filter) {
    if (!g_enabled)
        return 1;
    if (filter.empty())
        return 0;

    int user = effective_user(username);
    if (user < 0)
        return 0;

    for (int i = 0; i < g_rule_count; i++) {
        acl_rule_t *r = &g_rules[i];
        if (r->user == user && (r->actions & ACL_READ) && filter_covers(r->filter, filter))
            return 1;
    }
    return 0;
}

} // namespace edgemq
