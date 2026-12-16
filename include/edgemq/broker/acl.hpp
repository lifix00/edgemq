#pragma once

#include <stddef.h>
#include <string_view>

namespace edgemq {

// 加载 ACL 文件；path 为 nullptr/空时关闭 ACL（全部允许）。
// 返回 0 成功，-1 文件或语法错误。
int acl_init(const char *path);

// 释放/重置 ACL 状态（静态存储，主要用于测试/退出）
void acl_cleanup(void);

int acl_enabled(void);

// 发布授权：topic 可能包含 '/' 且不要求 NUL 结尾
int acl_check_publish(const char *username, std::string_view topic);

// 订阅授权：filter 是已校验的 topic filter，可能包含 +/#
int acl_check_subscribe(const char *username, std::string_view filter);

} // namespace edgemq
