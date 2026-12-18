#include "edgemq/broker/acl.hpp"
#include "edgemq/broker/subscription.hpp"

#include <algorithm>
#include <cstdio>
#include <fstream>
namespace edgemq {
namespace {
constexpr std::string_view whitespace = " \t\r\n\f\v";
std::string_view trim(std::string_view value) {
    auto start = value.find_first_not_of(whitespace);
    if (start == value.npos)
        return {};
    return value.substr(start, value.find_last_not_of(whitespace) - start + 1);
}
} // namespace
bool AccessControl::load(const char *path) {
    if (!path || !*path) {
        users_.clear();
        enabled_ = false;
        return true;
    }
    std::ifstream file(path);
    if (!file) {
        std::perror("open ACL file");
        return false;
    }
    decltype(users_) users;
    Rules *current = nullptr;
    unsigned lineNumber = 0, ruleCount = 0;
    auto fail = [&](const char *message) {
        std::fprintf(stderr, "ACL %s:%u: %s\n", path, lineNumber, message);
        return false;
    };
    std::string line;
    while (std::getline(file, line)) {
        ++lineNumber;
        if (line.find('\0') != line.npos)
            return fail("invalid NUL");
        auto text = trim(line);
        if (text.empty() || text.front() == '#')
            continue;
        auto command = text.substr(0, text.find_first_of(whitespace));
        auto arg = trim(text.substr(command.size()));
        if (command == "user") {
            if (arg.empty() || arg.size() >= 128)
                return fail("invalid user name");
            current = &users[std::string(arg)];
            if (users.size() > 64)
                return fail("too many users");
            continue;
        }
        if (command != "topic")
            return fail("unknown directive");
        if (!current)
            return fail("topic rule before user");
        auto access = arg.substr(0, arg.find_first_of(whitespace));
        Permission permission = Permission::ReadWrite;
        if (access == "read" || access == "write" || access == "readwrite") {
            if (access == "read")
                permission = Permission::Read;
            if (access == "write")
                permission = Permission::Write;
            arg = trim(arg.substr(access.size()));
        }
        if (arg.empty())
            return fail("missing topic filter");
        if (arg.size() >= MaxFilterLen || !validTopicFilter(arg))
            return fail("invalid topic filter");
        if (++ruleCount > 512)
            return fail("too many rules");
        current->push_back({permission, std::string(arg)});
    }
    if (!file.eof() || file.bad())
        return fail("read error");
    users_.swap(users);
    enabled_ = true;
    return true;
}
// 用它判断“一条 ACL filter 是否覆盖客户端请求的 filter”。
// 例如 rule=sensors/# 覆盖 requested=sensors/+/temp；
// rule=sensors/+ 不覆盖 requested=sensors/+/temp。
static bool covers(std::string_view rule, std::string_view requested) {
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

const AccessControl::Rules *AccessControl::rulesFor(std::string_view user) const {
    auto it = users_.find(user.empty() ? "anonymous" : user);
    if (it == users_.end())
        it = users_.find("*");
    return it == users_.end() ? nullptr : &it->second;
}
bool AccessControl::canPublish(std::string_view user, std::string_view topic) const {
    if (!enabled_)
        return true;
    auto rules = rulesFor(user);
    return rules && !topic.empty() && std::ranges::any_of(*rules, [&](const Rule &rule) {
               return rule.permission != Permission::Read && topicMatches(rule.filter, topic);
           });
}
bool AccessControl::canSubscribe(std::string_view user, std::string_view filter) const {
    if (!enabled_)
        return true;
    auto rules = rulesFor(user);
    return rules && !filter.empty() && std::ranges::any_of(*rules, [&](const Rule &rule) {
               return rule.permission != Permission::Write && covers(rule.filter, filter);
           });
}
} // namespace edgemq
