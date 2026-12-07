#pragma once

#include "storage/log_record.h"

// A physical row-header change. Benchmark tables use their layout ID. SQL
// records carry the physical name for recovery before opening the catalog.
class RowUnlockLogRecord final : public LogRecord {
public:
    table_id_t table_id = INVALID_TABLE_ID;
    Rid rid{};
    itemkey_t key{};
    tx_id_t old_holder{}, next_holder{}, commit_ts{};
    uint8_t next_home{}, next_queue{};
    bool stamp_version = false;
    bool stamp_creator = false;
    std::string table;

    RowUnlockLogRecord() { log_type_ = LogType::ROW_UNLOCK; }
    RowUnlockLogRecord(node_id_t writer, tx_id_t tid, table_id_t id, std::string name, Rid slot, itemkey_t row_key,
                       tx_id_t old_ts, tx_id_t next_ts, uint8_t home, uint8_t queue,
                       tx_id_t stamp, bool version, bool creator = false)
        : table_id(id), rid(slot), key(row_key), old_holder(old_ts), next_holder(next_ts), commit_ts(stamp),
          next_home(home), next_queue(queue), stamp_version(version), stamp_creator(creator), table(std::move(name)) {
        log_type_ = LogType::ROW_UNLOCK;
        log_node_id_ = writer;
        log_tid_ = tid;
        log_tot_len_ = FixedSize() + OptionalSize(Flags()) + table.size();
        CHECK(Valid());
    }

    void serialize(char* dest) const override {
        LogRecord::serialize(dest);
        char* p = dest + LOG_HEADER_SIZE;
        auto put = [&p](auto v) { memcpy(p, &v, sizeof(v)); p += sizeof(v); };
        put(table_id); put(rid.page_no_); put(rid.slot_no_); put(key); put(old_holder); put(Flags());
        if (next_holder) { put(next_holder); put(next_home); put(next_queue); }
        if (commit_ts) put(commit_ts);
        memcpy(p, table.data(), table.size());
    }
    void Decode(const char* data, uint32_t size) {
        CHECK(size >= FixedSize() && size <= LOG_REPLAY_BUFFER_SIZE);
        LogRecord::deserialize(data);
        CHECK(log_type_ == LogType::ROW_UNLOCK && log_tot_len_ == size);
        const char* p = data + LOG_HEADER_SIZE;
        auto get = [&p](auto& v) { memcpy(&v, p, sizeof(v)); p += sizeof(v); };
        uint8_t flags;
        get(table_id); get(rid.page_no_); get(rid.slot_no_); get(key); get(old_holder); get(flags);
        CHECK(flags < 16 && size >= FixedSize() + OptionalSize(flags));
        next_holder = commit_ts = 0;
        if (flags & Handoff) { get(next_holder); get(next_home); get(next_queue); }
        if (flags & Stamp) get(commit_ts);
        stamp_version = flags & Version;
        stamp_creator = flags & Creator;
        table.assign(p, data + size);
        CHECK(Flags() == flags && Valid());
    }
    void deserialize(const char* data) override {
        uint32_t size;
        memcpy(&size, data + OFFSET_LOG_TOT_LEN, sizeof(size));
        Decode(data, size);
    }
private:
    enum : uint8_t { Handoff = 1, Stamp = 2, Version = 4, Creator = 8 };
    uint8_t Flags() const {
        return (next_holder ? Handoff : 0) | (commit_ts ? Stamp : 0) |
               (stamp_version ? Version : 0) | (stamp_creator ? Creator : 0);
    }
    static constexpr size_t FixedSize() {
        return LOG_HEADER_SIZE + sizeof(table_id_t) + sizeof(page_id_t) + sizeof(int) + sizeof(itemkey_t) + sizeof(tx_id_t) + 1;
    }
    static size_t OptionalSize(uint8_t flags) {
        return ((flags & Handoff) ? sizeof(tx_id_t) + 2 : 0) + ((flags & Stamp) ? sizeof(tx_id_t) : 0);
    }
    bool Valid() const {
        return table_id >= 0 && rid.page_no_ > 0 && rid.slot_no_ >= 0 && old_holder && next_holder != old_holder &&
               (!next_holder || (next_home < MAX_REMOTE_NODE_NUM && next_queue < MAX_REMOTE_NODE_NUM)) &&
               (!(stamp_version || stamp_creator) || commit_ts) && table.find('\0') == std::string::npos &&
               log_tot_len_ <= LOG_REPLAY_BUFFER_SIZE;
    }
};
