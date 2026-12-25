#include "undo/redo.h"
#include <butil/logging.h>

namespace undo {
namespace {
void Put(char* p, uint64_t v, size_t n) {
    for (size_t i = 0; i < n; ++i) p[i] = char(v >> (8 * i));
}
uint64_t Get(const char* p, size_t n) {
    uint64_t v = 0;
    for (size_t i = 0; i < n; ++i) v |= uint64_t(uint8_t(p[i])) << (8 * i);
    return v;
}
constexpr uint32_t kCompactRedo = 4;
constexpr size_t kLegacyFixed = 4 + 4 + kKeyBytes + kTxnBytes + 4 + 4;
constexpr size_t kCompactFixed = kLegacyFixed - kTxnBytes;

bool HasRecord(Operation op) {
    return op == Operation::Append || op == Operation::FirstAppend;
}
}  // namespace
Redo::Redo() {
    log_type_ = LogType::UNDO_PAGE;
    log_tot_len_ = LOG_HEADER_SIZE + kCompactFixed + 8;
}
Redo::Redo(Operation op, PageKey key, mvcc::TxnId txn, uint64_t previous, uint32_t index, Record r,
           bool shared_page, std::optional<size_t> record_bytes) : Redo() {
    shared = shared_page;
    CHECK(!shared || HasRecord(op));
    operation = op;
    page = std::move(key);
    segment = std::move(txn);
    slot = index;
    record = std::move(r);
    Validate(page);
    Validate(segment);
    prev_lsn_ = previous;
    log_tid_ = segment.local;
    log_node_id_ = page.writer;
    CHECK(HasRecord(op) || op == Operation::Initialize || op == Operation::Seal);
    // New envelopes use the compact header. serialize() still checks the actual length.
    if (HasRecord(op)) {
        const size_t bytes = record_bytes ? *record_bytes : EncodedRecordSize(record);
        CHECK(bytes <= LOG_REPLAY_BUFFER_SIZE - log_tot_len_);
        log_tot_len_ += bytes;
    }
    CHECK(log_tot_len_ <= LOG_REPLAY_BUFFER_SIZE);
}
std::string Redo::Payload() const {
    std::string value = HasRecord(operation) ? EncodeRecord(record) : std::string();
    CHECK(HasRecord(operation) || operation == Operation::Initialize || operation == Operation::Seal);
    std::string out(legacy_encoding_ ? kLegacyFixed : kCompactFixed, '\0');
    size_t pos = 0;
    Put(&out[pos], shared ? kSharedPageFormat : (legacy_encoding_ ? kFormat : kCompactRedo), 4);
    pos += 4;
    Put(&out[pos], uint32_t(operation), 4);
    pos += 4;
    if (legacy_encoding_) {
        out.replace(pos, kKeyBytes, EncodeKey(page));
        pos += kKeyBytes;
        out.replace(pos, kTxnBytes, EncodeTxn(segment));
        pos += kTxnBytes;
    } else {
        // Page identity owns the undo namespace; the transaction ID is numeric.
        // The envelope supplies page.writer and segment.local.
        Put(&out[pos], uint32_t(page.kind), 4); pos += 4;
        out.replace(pos, 16, page.epoch); pos += 16;
        Put(&out[pos], page.number, 4); pos += 4;
        Put(&out[pos], page.generation, 8); pos += 8;
        pos += 4;  // reserved, as in the full PageKey
        Put(&out[pos], segment.home, 4); pos += 4;
    }
    Put(&out[pos], slot, 4);
    pos += 4;
    Put(&out[pos], value.size(), 4);
    out += value;
    return out;
}
void Redo::serialize(char* dest) const {
    CHECK(log_type_ == LogType::UNDO_PAGE && lsn_ > prev_lsn_ && log_node_id_ == int(page.writer) &&
          log_tid_ == segment.local);
    const auto payload = Payload();
    CHECK(log_tot_len_ == LOG_HEADER_SIZE + payload.size() + 8);
    LogRecord::serialize(dest);
    memcpy(dest + LOG_HEADER_SIZE, payload.data(), payload.size());
    Put(dest + log_tot_len_ - 8, Checksum({dest, log_tot_len_ - 8}), 8);
}
void Redo::Decode(const char* src, size_t size) {
    CHECK(size >= LOG_HEADER_SIZE + kCompactFixed + 8 && size <= LOG_REPLAY_BUFFER_SIZE);
    uint32_t length;
    memcpy(&length, src + OFFSET_LOG_TOT_LEN, 4);
    CHECK(length == size);
    CHECK(Get(src + size - 8, 8) == Checksum({src, size - 8})) << "undo redo checksum";
    // Copy the native legacy envelope without unaligned reinterpret_cast loads.
    memcpy(&log_type_, src + OFFSET_LOG_TYPE, sizeof(log_type_));
    memcpy(&lsn_, src + OFFSET_LSN, sizeof(lsn_));
    memcpy(&log_batch_id_, src + OFFSET_BATCH_ID, sizeof(log_batch_id_));
    memcpy(&log_tid_, src + OFFSET_LOG_TID, sizeof(log_tid_));
    memcpy(&log_node_id_, src + OFFSET_LOG_NODE_ID, sizeof(log_node_id_));
    memcpy(&prev_lsn_, src + OFFSET_PREV_LSN, sizeof(prev_lsn_));
    log_tot_len_ = length;
    size_t pos = LOG_HEADER_SIZE;
    const auto format = Get(src + pos, 4);
    shared = format == kSharedPageFormat;
    CHECK(shared || format == kFormat || format == kCompactRedo);
    legacy_encoding_ = format == kFormat;
    CHECK(!legacy_encoding_ || size >= LOG_HEADER_SIZE + kLegacyFixed + 8);
    pos += 4;
    operation = Operation(Get(src + pos, 4));
    CHECK(!shared || HasRecord(operation));
    pos += 4;
    if (legacy_encoding_) {
        CHECK(operation != Operation::FirstAppend);
        page = DecodeKey({src + pos, kKeyBytes});
        pos += kKeyBytes;
        segment = DecodeTxn({src + pos, kTxnBytes});
        pos += kTxnBytes;
    } else {
        page.kind = PageKind(Get(src + pos, 4)); pos += 4;
        page.epoch.assign(src + pos, 16); pos += 16;
        page.writer = log_node_id_;
        page.number = Get(src + pos, 4); pos += 4;
        page.generation = Get(src + pos, 8); pos += 8;
        CHECK(Get(src + pos, 4) == 0); pos += 4;
        segment = {uint32_t(Get(src + pos, 4)), log_tid_};
        pos += 4;
        Validate(page);
        Validate(segment);
    }
    slot = Get(src + pos, 4);
    pos += 4;
    const auto bytes = Get(src + pos, 4);
    pos += 4;
    CHECK(bytes == size - pos - 8);
    CHECK(log_type_ == LogType::UNDO_PAGE && lsn_ > prev_lsn_ && log_node_id_ == int(page.writer) &&
          log_tid_ == segment.local);
    if (HasRecord(operation))
        record = DecodeRecord({src + pos, size_t(bytes)});
    else {
        CHECK((operation == Operation::Initialize || operation == Operation::Seal) && bytes == 0 &&
              slot == 0);
    }
    if (operation == Operation::Initialize || operation == Operation::FirstAppend)
        CHECK(prev_lsn_ == 0 && slot == 0);
    else
        CHECK(prev_lsn_ > 0);
}
void Redo::deserialize(const char* src) {
    uint32_t size;
    memcpy(&size, src + OFFSET_LOG_TOT_LEN, 4);
    Decode(src, size);
}
void Redo::Apply(PageBytes& bytes, bool exists) const {
    CHECK(lsn_ > prev_lsn_ && log_node_id_ == int(page.writer) && log_tid_ == segment.local);
    if (!exists) {
        CHECK((operation == Operation::Initialize || operation == Operation::FirstAppend) &&
              prev_lsn_ == 0 && slot == 0);
        bytes = Initialize(page, segment, lsn_, shared);
        if (operation == Operation::FirstAppend) Append(bytes, 0, record, 0, lsn_, shared ? &segment : nullptr);
        return;
    }
    const auto h = Inspect(bytes);
    CHECK(h.key == page && h.shared == shared && (shared || h.segment == segment));
    if (h.lsn >= lsn_) {
        switch (operation) {
            case Operation::Initialize:
                CheckInitializeReplay(bytes, lsn_);
                break;
            case Operation::FirstAppend:
                CHECK(h.init_lsn == lsn_ && slot == 0 && prev_lsn_ == 0);
                [[fallthrough]];
            case Operation::Append:
                CheckAppendReplay(bytes, slot, record, prev_lsn_, lsn_, &segment);
                break;
            case Operation::Seal:
                CHECK(h.seal_lsn == lsn_ && h.seal_previous == prev_lsn_);
                break;
            default:
                LOG(FATAL) << "unknown undo redo operation";
        }
        return;
    }
    CHECK(h.lsn == prev_lsn_) << "undo page predecessor not replayed";
    switch (operation) {
        case Operation::Append:
            Append(bytes, slot, record, prev_lsn_, lsn_, shared ? &segment : nullptr);
            break;
        case Operation::Seal:
            Seal(bytes, prev_lsn_, lsn_);
            break;
        default:
            LOG(FATAL) << "undo page reinitialized";
    }
}
}  // namespace undo
