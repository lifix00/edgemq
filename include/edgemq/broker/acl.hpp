#pragma once
#include <map>
#include <string>
#include <string_view>
#include <vector>
namespace edgemq {
class AccessControl {
    enum class Permission { Read, Write, ReadWrite };
    struct Rule {
        Permission permission;
        std::string filter;
    };
    using Rules = std::vector<Rule>;
    std::map<std::string, Rules, std::less<>> users_;
    bool enabled_{};
    const Rules *rulesFor(std::string_view user) const;

  public:
    bool load(const char *path);
    bool enabled() const { return enabled_; }
    bool canPublish(std::string_view user, std::string_view topic) const;
    bool canSubscribe(std::string_view user, std::string_view filter) const;
};
} // namespace edgemq
