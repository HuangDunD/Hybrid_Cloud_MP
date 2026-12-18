#pragma once

#include <stdexcept>
#include "storage/log_record.h"
#include "compute_node/prepared_txn.h"

// Existing native log header, followed by LE32 payload length, protobuf
// PrepareRequest and LE64 FNV-1a checksum over header + length + payload.
// A complete validated record represents the participant's YES, not COMMIT.
class PreparedLogRecord : public LogRecord {
public:
    static constexpr size_t kEnvelopeSize = LOG_HEADER_SIZE + 4 + 8;
    PreparedLogRecord() {
        log_type_ = LogType::PREPARED;
        log_batch_id_ = INVALID_BATCH_ID;
        prev_lsn_ = INVALID_LSN;
        log_tot_len_ = kEnvelopeSize;
    }
    // The RPC and retry registry keep the complete write set. Construct a
    // separate WAL message so neither is mutated or copied into the vote.
    explicit PreparedLogRecord(const twopc_service::PrepareRequest& r, LLSN last_install = 0)
        : PreparedLogRecord() {
        if (!prepared_2pc::ValidRequest(r) || !Fits(r))
            throw std::invalid_argument("invalid or oversized prepared write set");
        if (last_install) {
            if (r.decision_rule() == twopc_service::PrepareRequest::LEGACY)
                throw std::invalid_argument("legacy Prepare needs the write set");
            for (const auto& w : r.writes()) {
                if (!w.value().empty() || w.undo().empty())
                    throw std::invalid_argument("compact Prepare requires installed writes");
                const auto ref = undo::DecodeRef(w.undo());
                if (ref.empty() || ref.page.writer != uint32_t(r.participant_node()) || ref.lsn >= last_install)
                    throw std::invalid_argument("invalid Prepare undo prefix");
            }
            twopc_service::PrepareRequest vote;
            vote.set_transaction_id(r.transaction_id());
            vote.set_protocol_version(r.protocol_version());
            *vote.mutable_identity() = r.identity();
            vote.set_start_ts(r.start_ts());
            vote.set_commit_ts(r.commit_ts());
            *vote.mutable_participants() = r.participants();
            vote.set_participant_node(r.participant_node());
            *vote.mutable_mvcc() = r.mvcc();
            vote.set_decision_rule(r.decision_rule());
            vote.set_last_install_lsn(last_install);
            payload_ = vote.SerializeAsString();
        } else {
            payload_ = r.SerializeAsString();
        }
        log_tid_ = r.transaction_id();
        log_node_id_ = r.participant_node();
        log_tot_len_ += payload_.size();
    }
    static bool Fits(const twopc_service::PrepareRequest& r) {
        return r.ByteSizeLong() <= LOG_REPLAY_BUFFER_SIZE - kEnvelopeSize;
    }
    // Bound the *durable* request before reserving a CTS or installing rows.
    // Values disappear after stamped installs; physical IDs and refs may grow.
    // Two int32 IDs, their tags and enclosing protobuf length varints fit in 32 B.
    static bool FitsAfterInstall(const twopc_service::PrepareRequest& r) {
        size_t bound = r.ByteSizeLong();
        for (const auto& w : r.writes()) {
            if (r.decision_rule() != twopc_service::PrepareRequest::LEGACY) bound -= w.value().size();
            if (r.keys_only()) bound += 32;
            if (r.has_mvcc() && w.undo().empty()) bound += undo::kRefBytes + 12;
        }
        return bound <= LOG_REPLAY_BUFFER_SIZE - kEnvelopeSize;
    }
    const std::string& payload() const { return payload_; }
    void serialize(char* dest) const override {
        LogRecord::serialize(dest);
        PutLE(dest + LOG_HEADER_SIZE, payload_.size(), 4);
        memcpy(dest + LOG_HEADER_SIZE + 4, payload_.data(), payload_.size());
        PutLE(dest + log_tot_len_ - 8, Checksum(dest, log_tot_len_ - 8), 8);
    }
    // Bounded decoder for replay and format checks; never reads an incomplete record.
    bool Decode(const char* src, size_t available, twopc_service::PrepareRequest* parsed = nullptr) {
        if (available < kEnvelopeSize) return false;
        uint32_t length;
        memcpy(&length, src + OFFSET_LOG_TOT_LEN, sizeof(length));
        if (length < kEnvelopeSize || length > LOG_REPLAY_BUFFER_SIZE || length > available) return false;
        const uint64_t payload_size = GetLE(src + LOG_HEADER_SIZE, 4);
        if (payload_size != length - kEnvelopeSize ||
            GetLE(src + length - 8, 8) != Checksum(src, length - 8)) return false;
        twopc_service::PrepareRequest request;
        if (!request.ParseFromArray(src + LOG_HEADER_SIZE + 4, payload_size)) return false;
        LogRecord::deserialize(src);
        if (request.last_install_lsn()) {
            if (request.last_install_lsn() >= lsn_ || request.keys_only() || request.writes_size() ||
                request.decision_rule() == twopc_service::PrepareRequest::LEGACY ||
                !prepared_2pc::ValidPrepareMetadata(request)) return false;
        } else if (!prepared_2pc::ValidRequest(request)) return false;
        if (log_type_ != LogType::PREPARED || log_tid_ != request.transaction_id() ||
            log_node_id_ != request.participant_node() || prev_lsn_ != INVALID_LSN) return false;
        payload_.assign(src + LOG_HEADER_SIZE + 4, payload_size);
        if (parsed) parsed->Swap(&request);
        return true;
    }
    void deserialize(const char* src) override {
        uint32_t length;
        memcpy(&length, src + OFFSET_LOG_TOT_LEN, sizeof(length));
        if (!Decode(src, length)) throw std::runtime_error("invalid PREPARED log record");
    }
private:
    static void PutLE(char* p, uint64_t value, size_t n) {
        for (size_t i = 0; i < n; ++i) p[i] = static_cast<char>(value >> (8 * i));
    }
    static uint64_t GetLE(const char* p, size_t n) {
        uint64_t value = 0;
        for (size_t i = 0; i < n; ++i) value |= uint64_t(static_cast<unsigned char>(p[i])) << (8 * i);
        return value;
    }
    static uint64_t Checksum(const char* p, size_t n) {
        uint64_t hash = 14695981039346656037ULL;
        for (size_t i = 0; i < n; ++i) { hash ^= static_cast<unsigned char>(p[i]); hash *= 1099511628211ULL; }
        return hash;
    }
    std::string payload_;
};
