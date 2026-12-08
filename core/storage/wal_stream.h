#pragma once
#include <brpc/stream.h>
#include <cerrno>

namespace wal {
inline int WriteStreamMessage(brpc::StreamId id, const butil::IOBuf& message) {
    for (;;) {
        int error = brpc::StreamWrite(id, message);
        if (error != EAGAIN) return error;
        error = brpc::StreamWait(id, nullptr);
        if (error) return error;
    }
}
}
