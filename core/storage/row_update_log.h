#pragma once
#include "storage/log_record.h"
#include "undo/format.h"
#include <butil/crc32c.h>

// Existing-slot MVCC main-row redo. The row codec carries the target version,
// row identity and undo head; its value field holds either the full value or
// the replacement span. Lock ownership and commit stamps have their own WAL.
class RowUpdateLogRecord final : public LogRecord {
public:
    RowUpdateLogRecord() { log_type_ = LogType::ROW_UPDATE; }
    RowUpdateLogRecord(node_id_t writer, tx_id_t tid, std::string name, bool rollback,
                       const undo::RowImage& before, const undo::RowImage& after,
                       const std::optional<undo::ValueChange>& change = std::nullopt)
        : target{after.id, after.version, after.previous, {}}, table(std::move(name)), rollback(rollback) {
        CHECK(before.id == after.id && !after.value.empty() && after.value.size() <= undo::kMaxValueBytes);
        log_type_ = LogType::ROW_UPDATE;
        log_node_id_ = writer;
        log_tid_ = tid;
        value_size = after.value.size();
        if (change) {
            CHECK(!rollback && change->length == value_size && before.value.size() == value_size);
            CHECK(change->span.first <= value_size && change->span.second <= value_size - change->span.first);
        }
        // The WAL queue outlives the caller. Own just the bytes we will serialize,
        // without first allocating a full row for a short replacement span.
        if (before.value.size() == after.value.size() && before.version.deleted == after.version.deleted) {
            const auto [first, count] = change ? change->span : undo::ChangedSpan(before.value, after.value);
            if (count + kSpanBytes < value_size) {
                span = true;
                offset = count ? first : 0;
                target.value.assign(after.value, first, count);
            }
        }
        if (!span) target.value = after.value;
        crc = change && change->successor_crc ? *change->successor_crc
                                              : butil::crc32c::Value(after.value.data(), after.value.size());
        log_tot_len_ = kFixed + (span ? kSpanBytes : 0) + table.size() + undo::kRowFixedBytes + target.value.size();
        CHECK(table.size() <= UINT16_MAX && log_tot_len_ <= LOG_REPLAY_BUFFER_SIZE);
    }

    void serialize(char* dest) const override {
        LogRecord::serialize(dest);
        char* p = dest + LOG_HEADER_SIZE;
        auto put = [&p](auto value) { memcpy(p, &value, sizeof(value)); p += sizeof(value); };
        put(uint8_t((rollback ? 1 : 0) | (span ? 2 : 0)));
        put(uint16_t(table.size()));
        put(crc);
        if (span) { put(value_size); put(offset); }
        memcpy(p, table.data(), table.size());
        p += table.size();
        const auto encoded = undo::EncodeRow(target);
        CHECK(p + encoded.size() == dest + log_tot_len_);
        memcpy(p, encoded.data(), encoded.size());
    }

    void Decode(const char* data, uint32_t size) {
        CHECK(size >= kFixed + undo::kRowFixedBytes && size <= LOG_REPLAY_BUFFER_SIZE);
        LogRecord::deserialize(data);
        CHECK(log_type_ == LogType::ROW_UPDATE && log_tot_len_ == size);
        const char* p = data + LOG_HEADER_SIZE;
        auto get = [&p](auto& value) { memcpy(&value, p, sizeof(value)); p += sizeof(value); };
        uint8_t flags;
        uint16_t name_size;
        get(flags); get(name_size); get(crc);
        CHECK(flags <= 3);
        rollback = flags & 1;
        span = flags & 2;
        CHECK(size >= kFixed + (span ? kSpanBytes : 0) + name_size + undo::kRowFixedBytes);
        offset = 0;
        if (span) { get(value_size); get(offset); }
        table.assign(p, name_size);
        CHECK(table.find('\0') == std::string::npos);
        p += name_size;
        target = undo::DecodeRow({p, size_t(data + size - p)});
        if (!span) value_size = target.value.size();
        CHECK(value_size && value_size <= undo::kMaxValueBytes && offset <= value_size &&
              target.value.size() <= size_t(value_size - offset));
        CHECK(target.version.initial == target.previous.empty());
        if (!rollback) {
            CHECK(!target.previous.empty() && target.version.creator.local == log_tid_ &&
                  target.previous.page.writer == uint32_t(log_node_id_) && target.previous.lsn < lsn_);
        }
    }
    void deserialize(const char* data) override {
        uint32_t size;
        memcpy(&size, data + OFFSET_LOG_TOT_LEN, sizeof(size));
        Decode(data, size);
    }

    // Overwriting the span twice gives the same result even if the first
    // recovery stopped after writing row bytes but before advancing page LSN.
    undo::RowImage Reconstruct(std::string_view base, uint32_t* verified_crc = nullptr) const {
        CHECK(base.size() == value_size);
        auto row = target;
        if (span) {
            row.value.assign(base.data(), base.size());
            row.value.replace(offset, target.value.size(), target.value);
        }
        CHECK(butil::crc32c::Value(row.value.data(), row.value.size()) == crc)
            << "row redo base is damaged; recovery requires a verified base page";
        if (verified_crc) *verified_crc = crc;
        return row;
    }

    undo::RowImage target;
    std::string table;
    bool rollback = false, span = false;
    uint16_t value_size = 0, offset = 0;
private:
    uint32_t crc = 0;
    static constexpr size_t kFixed = LOG_HEADER_SIZE + 1 + sizeof(uint16_t) + sizeof(uint32_t);
    static constexpr size_t kSpanBytes = 2 * sizeof(uint16_t);
};
