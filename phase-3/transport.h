#pragma once
#include "raft_types.h"
#include <string>

namespace dynamolite {

// How one Raft node reaches another.
//
// Raft's correctness does not depend on the network being reliable. Messages
// may be dropped, delayed, reordered, or duplicated, and the algorithm must
// still never produce two leaders in one term or lose a committed entry. So the
// transport is deliberately allowed to fail: every method returns false for
// "could not deliver", and every caller must treat that as normal.
//
// Two implementations ship with this phase:
//
//   InProcTransport - nodes are objects in one process, with a fault injector
//                     that can partition the network deterministically. This is
//                     what the tests use, because "cut node B off from C at
//                     exactly this moment" is impossible to arrange reliably
//                     over real sockets.
//
//   TcpTransport    - real length-prefixed TCP between separate OS processes,
//                     so the cluster can actually run as several programs.
//
// The Raft implementation cannot tell which one it is using. That is the point:
// if correctness depended on the transport, the tests would not prove anything
// about the real deployment.
class Transport {
public:
    virtual ~Transport() = default;

    // Return false if the message could not be delivered or no reply arrived.
    // A false return is indistinguishable from "the peer is down", and Raft
    // treats both identically — which is exactly right, because from the
    // sender's point of view they ARE identical.
    virtual bool send_request_vote(const std::string& to,
                                   const RequestVoteArgs& args,
                                   RequestVoteReply& reply) = 0;

    virtual bool send_append_entries(const std::string& to,
                                     const AppendEntriesArgs& args,
                                     AppendEntriesReply& reply) = 0;

    // Ship a snapshot to a follower whose needed entries are already compacted
    // away. Default returns false so transports that predate Phase 3 (and tests
    // that never compact) need no changes — a false here just means the leader
    // keeps retrying AppendEntries, which is harmless when no snapshot is needed.
    virtual bool send_install_snapshot(const std::string& /*to*/,
                                       const InstallSnapshotArgs& /*args*/,
                                       InstallSnapshotReply& /*reply*/) {
        return false;
    }
};

} // namespace dynamolite
