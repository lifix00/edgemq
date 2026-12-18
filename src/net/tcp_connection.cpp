#include "edgemq/net/tcp_connection.hpp"
#include <cerrno>
#include <cstdio>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <unistd.h>
namespace edgemq {
namespace {
int tls_no_passwd(char *buf, int size, int rwflag, void *userdata) {
    (void)buf;
    (void)size;
    (void)rwflag;
    (void)userdata;
    // 不交互式询问密码；加密私钥请先解密或使用无密码 key。
    return 0;
}

void tls_log_errors(const char *what) {
    unsigned long err;
    int had_error = 0;
    while ((err = ERR_get_error()) != 0) {
        char buf[256];
        ERR_error_string_n(err, buf, sizeof(buf));
        fprintf(stderr, "%s: %s\n", what, buf);
        had_error = 1;
    }
    if (!had_error)
        fprintf(stderr, "%s\n", what);
}
} // namespace

void SslDeleter::operator()(ssl_st *ssl) const noexcept {
    SSL_free(ssl);
}

int TlsContext::configure(const char *cert, const char *key) {
    if (!cert && !key)
        return 0;
    if (!cert || !key) {
        fprintf(stderr, "TLS requires both --tls-cert and --tls-key\n");
        return -1;
    }

    OPENSSL_init_ssl(0, nullptr);
    decltype(context_) ctx{SSL_CTX_new(TLS_server_method())};
    if (!ctx) {
        tls_log_errors("SSL_CTX_new");
        return -1;
    }

    SSL_CTX_set_min_proto_version(ctx.get(), TLS1_2_VERSION);
    long tls_opts = SSL_OP_NO_COMPRESSION | SSL_OP_CIPHER_SERVER_PREFERENCE;
#ifdef SSL_OP_NO_RENEGOTIATION
    tls_opts |= SSL_OP_NO_RENEGOTIATION;
#endif
    SSL_CTX_set_options(ctx.get(), tls_opts);
    SSL_CTX_set_mode(ctx.get(),
                     SSL_MODE_ENABLE_PARTIAL_WRITE | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER);
    SSL_CTX_set_default_passwd_cb(ctx.get(), tls_no_passwd);

    if (SSL_CTX_use_certificate_chain_file(ctx.get(), cert) != 1) {
        tls_log_errors("load TLS certificate");
        return -1;
    }
    if (SSL_CTX_use_PrivateKey_file(ctx.get(), key, SSL_FILETYPE_PEM) != 1) {
        tls_log_errors("load TLS private key");
        return -1;
    }
    if (SSL_CTX_check_private_key(ctx.get()) != 1) {
        tls_log_errors("TLS certificate/private key mismatch");
        return -1;
    }

    context_ = std::move(ctx);
    return 0;
}

void TlsContext::Deleter::operator()(ssl_ctx_st *ctx) const noexcept {
    SSL_CTX_free(ctx);
}
TlsStream::~TlsStream() {
    if (handle_ && handshakeComplete_)
        SSL_shutdown(handle_.get());
}
bool TlsStream::attach(int fd, ssl_ctx_st *serverContext) {
    if (!serverContext)
        return true;
    handle_.reset(SSL_new(serverContext));
    if (!handle_ || SSL_set_fd(handle_.get(), fd) != 1)
        return false;
    SSL_set_accept_state(handle_.get());
    return true;
}
bool TlsStream::handshake() {
    if (ready())
        return true;
    ERR_clear_error();
    int result = SSL_accept(handle_.get());
    handshakeComplete_ = result == 1;
    if (handshakeComplete_) {
        handshakeNeedsWrite_ = false;
        return true;
    }
    int error = SSL_get_error(handle_.get(), result);
    handshakeNeedsWrite_ = error == SSL_ERROR_WANT_WRITE;
    if (handshakeNeedsWrite_ || error == SSL_ERROR_WANT_READ)
        return true;
    tls_log_errors("TLS handshake");
    return false;
}
ssize_t TlsStream::read(char *destination, size_t capacity) {
    ERR_clear_error();
    size_t bytes{};
    int result = SSL_read_ex(handle_.get(), destination, capacity, &bytes);
    readNeedsWrite_ = false;
    if (result == 1)
        return bytes;
    int error = SSL_get_error(handle_.get(), result);
    readNeedsWrite_ = error == SSL_ERROR_WANT_WRITE;
    if (error == SSL_ERROR_ZERO_RETURN)
        return 0;
    if (readNeedsWrite_ || error == SSL_ERROR_WANT_READ)
        errno = EAGAIN;
    else {
        tls_log_errors("TLS read");
        errno = EIO;
    }
    return -1;
}
ssize_t TlsStream::write(const char *data, size_t length) {
    // A retry must cover exactly the original bytes even if more frames arrived.
    if (retryLength_ > length) {
        errno = EINVAL;
        return -1;
    }
    if (!retryLength_)
        retryLength_ = length;
    ERR_clear_error();
    size_t bytes{};
    int result = SSL_write_ex(handle_.get(), data, retryLength_, &bytes);
    writeNeedsRead_ = false;
    if (result == 1) {
        retryLength_ = 0;
        return bytes;
    }
    int error = SSL_get_error(handle_.get(), result);
    writeNeedsRead_ = error == SSL_ERROR_WANT_READ;
    if (writeNeedsRead_ || error == SSL_ERROR_WANT_WRITE)
        errno = EAGAIN;
    else {
        tls_log_errors("TLS write");
        errno = EIO;
    }
    return -1;
}
ssize_t TcpConnection::read(char *destination, size_t capacity) {
    return encrypted() ? tls_.read(destination, capacity) : ::read(fd(), destination, capacity);
}
ssize_t TcpConnection::write(const char *data, size_t length) {
    return encrypted() ? tls_.write(data, length) : ::write(fd(), data, length);
}
} // namespace edgemq
