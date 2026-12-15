#pragma once

#include <bthread/countdown_event.h>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace mvcc {
using Timestamp = uint64_t;
using NodeId = uint32_t;

struct TxnId {
    NodeId home = 0;
    uint64_t local = 0;
    bool operator==(const TxnId& x) const {
        return home == x.home && local == x.local;
    }
    bool operator<(const TxnId& x) const {
        if (home != x.home) return home < x.home;
        return local < x.local;
    }
};
// Pre-upgrade WAL without timestamps shares one recovery floor. Later WAL
// preserves each exact commit timestamp, including gaps in the TSO sequence.
struct Recovery {
    Timestamp max_commit_ts = 0;
    uint64_t last_local = 0;
    uint32_t undo_pages = 0;
    struct Range {
        uint64_t first, last;
        Timestamp first_commit_ts = 0;
    };
    using IdRanges = std::map<NodeId, std::vector<Range>>;
    IdRanges committed, aborted;
};
struct Context {
    TxnId id;
    Timestamp snapshot = 0;
    bool operator==(const Context& x) const { return id == x.id && snapshot == x.snapshot; }
};
enum class State { Active, Committing, Committed, Aborted, ReadOnlyFinished };
struct Status {
    State state = State::Active;
    Timestamp commit_ts = 0; // nonzero only for a durable commit decision
};
// A snapshot handle has no mutator. Only SnapshotNode can issue it.
class Snapshot {
public:
    const Context& context() const { return context_; }
private:
    explicit Snapshot(Context c) : context_(std::move(c)) {}
    Context context_;
    friend class SnapshotNode;
};

// Both operations belong to one cluster-wide timestamp order. Snapshot reads the last
// timestamp issued. Commit allocates a fresh timestamp above the view.
struct RemoteTso {
    std::function<Timestamp()> snapshot;
    std::function<Timestamp(Timestamp)> commit;
    // Client policy: allow a reader to force one replacement timestamp.
    bool allow_commit_ts_push = true;
};

class SnapshotNode {
public:
    SnapshotNode(NodeId self, std::set<NodeId> members,
                 RemoteTso remote_tso, const Recovery& recovery = {});
    Snapshot Begin(uint64_t local_id);
    bool CommitTsPushEnabled() const { return remote_tso_.allow_commit_ts_push; }
    uint64_t PendingTitWaiters() const;
    Timestamp AllocateCommitTs(const Context& context);
    void CertifyRemoteCommit(const Context& context, Timestamp commit_ts);
    // Publish a durable pre-commit abort while exported snapshots are still draining.
    void CertifyAbort(const Context& context);
    std::optional<Status> ReadCreatorAt(const TxnId& creator, Timestamp snapshot) const;
    void CacheRemoteTerminal(const TxnId& creator, const Status& status) const;
    // Export pins home until RemoteFinished; one execution lifetime per participant.
    Context Export(const Snapshot& snapshot, NodeId participant);
    Snapshot RemoteRead(const Context&) const;
    bool Attach(const Context& context); // false for a delayed duplicate after Finish
    Snapshot Imported(const Context& context) const;
    // Home-side participant view: the transaction that began here also owns
    // rows on this node, so it reuses its own registration instead of Attach.
    Snapshot Local(const Context& context) const;
    void Finish(const Context& context);
    void RemoteFinished(const Context& context, NodeId participant);
    void End(const Snapshot& snapshot, State outcome = State::ReadOnlyFinished);
    std::optional<Status> Lookup(const TxnId& id) const;
private:
    struct Registration {
        Context context;
        bool ended = false;
        std::map<NodeId, bool> exports; // true = remote execution drained
    };
    struct PendingCommit {
        PendingCommit(Timestamp snapshot, bool allow_push)
            : writer_snapshot(snapshot), floor(snapshot), can_push(allow_push) {}
        const Timestamp writer_snapshot;
        // Under mutex_, readers may raise this exclusive lower bound until
        // the allocator processes the first reply. Only the final C is exposed.
        mutable Timestamp floor;
        bool can_push;
        Timestamp commit_ts = 0; // the home installs this entry before asking the TSO
        mutable std::shared_ptr<bthread::CountdownEvent> changed;
        std::shared_ptr<bthread::CountdownEvent> WaitHandle() const;
        void Notify();
    };
    std::map<TxnId, PendingCommit> committing_;
    mutable uint64_t tit_waiters_ = 0;
    const RemoteTso remote_tso_;
    std::optional<Status> LookupLocked(const TxnId& id) const;
    void Validate(const Context& context) const;
    const Recovery::IdRanges recovered_commits_, recovered_aborts_;
    const Timestamp recovery_floor_;
    Timestamp legacy_floor_ = 0;
    const NodeId self_;
    const std::set<NodeId> members_;
    mutable std::mutex mutex_;
    std::map<TxnId, Registration> registrations_;
    mutable std::map<TxnId, Status> outcomes_;
};

struct Version {
    TxnId creator; // independent of any current tuple-lock owner
    bool initial = false;
    bool deleted = false;
    Timestamp commit_hint = 0; // Certified main-row CSN; omitted from logical undo/WAL images.
};
enum class Visibility { Value, NotFound, FollowHistory, NeedStatus };
enum class WriteCheck { Allowed, SnapshotConflict, WaitForWriter, FollowHistory, NeedStatus };
// status is resolved from the candidate's creator, never from the tuple lock.
Visibility Visible(const Snapshot& reader, const Version& version, std::optional<Status> status);
// Caller holds the row write permission and scans past aborted versions. Own
// versions are allowed only after the first-overwrite check has already passed.
WriteCheck CheckWrite(const Snapshot& writer, const Version& latest, std::optional<Status> status);
} // namespace mvcc
