#include "edgemq/net/socket.hpp"

#include <cerrno>
#include <gtest/gtest.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <type_traits>

using edgemq::Socket;
static_assert(!std::is_copy_constructible_v<Socket>);
static_assert(!std::is_copy_assignable_v<Socket>);
static_assert(std::is_nothrow_move_constructible_v<Socket>);
static_assert(std::is_nothrow_move_assignable_v<Socket>);

bool closed(int fd) {
    return ::fcntl(fd, F_GETFD) == -1 && errno == EBADF;
}

TEST(SocketTest, MoveTransfersOwnershipAndClosesReplacedDescriptor) {
    int pair[2];
    ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, pair), 0);
    {
        Socket first(pair[0]);
        Socket second(pair[1]);
        Socket moved(std::move(first));
        EXPECT_EQ(first.fd(), -1);
        ASSERT_EQ(moved.fd(), pair[0]);

        char byte{};
        ASSERT_EQ(::write(moved.fd(), "x", 1), 1);
        ASSERT_EQ(::read(second.fd(), &byte, 1), 1);
        EXPECT_EQ(byte, 'x');

        second = std::move(moved);
        EXPECT_EQ(moved.fd(), -1);
        EXPECT_EQ(second.fd(), pair[0]);
        EXPECT_TRUE(closed(pair[1]));
        EXPECT_NE(::fcntl(second.fd(), F_GETFD), -1);
    }
    EXPECT_TRUE(closed(pair[0]));
}

TEST(SocketTest, NonBlockingModeCanBeToggled) {
    int pair[2];
    ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, pair), 0);
    Socket first(pair[0]), second(pair[1]);
    first.setNonBlocking(true);
    EXPECT_NE(::fcntl(first.fd(), F_GETFL) & O_NONBLOCK, 0);
    first.setNonBlocking(false);
    EXPECT_EQ(::fcntl(first.fd(), F_GETFL) & O_NONBLOCK, 0);
}
