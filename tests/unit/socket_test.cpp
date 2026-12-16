#include "edgemq/net/socket.hpp"

#include <cerrno>
#include <fcntl.h>
#include <gtest/gtest.h>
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

using edgemq::UniqueFd;
static_assert(!std::is_copy_constructible_v<UniqueFd>);
static_assert(!std::is_copy_assignable_v<UniqueFd>);
static_assert(std::is_nothrow_move_constructible_v<UniqueFd>);
static_assert(std::is_nothrow_move_assignable_v<UniqueFd>);

TEST(UniqueFdTest, ResetWithSameDescriptorKeepsItOpen) {
    int raw = ::open("/dev/null", O_RDONLY);
    ASSERT_GE(raw, 0);
    UniqueFd owner(raw);
    owner.reset(raw);
    EXPECT_EQ(owner.get(), raw);
    EXPECT_TRUE(static_cast<bool>(owner));
    EXPECT_NE(::fcntl(raw, F_GETFD), -1);
}

TEST(UniqueFdTest, ReleaseTransfersOwnershipWithoutClosing) {
    int raw = ::open("/dev/null", O_RDONLY);
    ASSERT_GE(raw, 0);
    UniqueFd owner(raw);
    int released = owner.release();
    EXPECT_EQ(released, raw);
    EXPECT_EQ(owner.get(), -1);
    EXPECT_FALSE(static_cast<bool>(owner));
    EXPECT_NE(::fcntl(released, F_GETFD), -1);
    ::close(released);
}

TEST(UniqueFdTest, ResetNewDescriptorClosesOld) {
    int old_fd = ::open("/dev/null", O_RDONLY);
    int new_fd = ::open("/dev/null", O_RDONLY);
    ASSERT_GE(old_fd, 0);
    ASSERT_GE(new_fd, 0);
    UniqueFd owner(old_fd);
    owner.reset(new_fd);
    EXPECT_EQ(owner.get(), new_fd);
    EXPECT_TRUE(closed(old_fd));
    EXPECT_NE(::fcntl(new_fd, F_GETFD), -1);
}
