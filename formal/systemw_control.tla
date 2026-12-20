---------------------------- MODULE systemw_control ----------------------------
(*
  systemw control-plane / ownership / graceful handoff / lease model.

  Scope:
  - One instance, N nodes, a committed control-plane state (Raft log abstraction).
  - OpenRaft is NOT re-modeled. Control operations are atomic commits that
    require a majority of the committed Active set to be reachable. Nodes have a
    local replicated view that only changes when they synchronize with the
    control plane.
  - A node may execute user work only while it is the locally-known owner and
    its local lease has not expired.
  - Graceful handoff: Running -> Draining -> Frozen -> Staged -> Commit -> Active.
  - Failure/partition: a node that cannot reach a control quorum can keep
    running only until its local lease expires; another Active node may take
    over after the old lease expiry plus 2*Skew (skew margin), and only through
    a committed control entry with a new epoch.
  - Active Membership changes follow joint consensus: majority of the old Active
    set AND majority of the new Active set must be reachable.

  Clock abstraction:
  `now` is the control-plane time. Every node's local clock is within +/- Skew
  of `now`, but each node acts only on its own local clock:
    * an owner executes only while local_clock < lease_until. This is possible
      for control-plane times `now < lease_until + Skew` (slow local clock),
      which the model uses as its conservative execution envelope; and
    * a takeover requires the target's local clock >= lease_until + 2*Skew.
      The earliest such instant is control-plane time `now >= lease_until + Skew`
      (fast local clock), which the model uses as its conservative takeover
      envelope.
  Therefore the execution envelope ends strictly before the takeover envelope
  begins (both at control-plane time boundary `lease_until + Skew`). The
  model over-approximates node actions (it assumes the slowest old clock and
  fastest new clock), so safety checked here covers every local clock offset
  within +/- Skew.
*)

EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
  Nodes,
  MaxTime,
  MaxEpoch,
  LeaseLen,
  Skew,
  Policy

ASSUME
  /\ Policy \in {"Strict", "BoundedLease", "Optimistic"}
  /\ Nodes # {}
  /\ MaxTime > 0
  /\ MaxEpoch > 1
  /\ LeaseLen > 0
  /\ Skew >= 0

NoNode == "none"
NodeOrNone == Nodes \cup {NoNode}
FirstNode == CHOOSE n \in Nodes : TRUE

VARIABLES
  now, crashed, isolated, active,
  owner, epoch, lease,
  vOwner, vEpoch, vLease,
  st, staged, handoffFrom, handoffTo

vars == << now, crashed, isolated, active, owner, epoch, lease,
          vOwner, vEpoch, vLease, st, staged, handoffFrom, handoffTo >>

Up == Nodes \ (crashed \cup isolated)

QuorumAvailable(S) ==
  2 * Cardinality(S \cap Up) > Cardinality(S)

LeaseValid(n) ==
  (* Conservative control-plane envelope for `local_clock[n] < lease_until`:
     the slowest local clock is `now - Skew`. *)
  vLease[n] > 0 /\ now < vLease[n] + Skew

CanExecute(n) ==
  /\ st[n] = "Running"
  /\ n \notin crashed
  /\ vOwner[n] = n
  /\ LeaseValid(n)

-----------------------------------------------------------------------------

Init ==
  /\ now = 0
  /\ crashed = {}
  /\ isolated = {}
  /\ active = Nodes
  /\ owner = FirstNode
  /\ epoch = 1
  /\ lease = LeaseLen
  /\ vOwner = [ n \in Nodes |-> FirstNode ]
  /\ vEpoch = [ n \in Nodes |-> 1 ]
  /\ vLease = [ n \in Nodes |-> LeaseLen ]
  /\ st = [ n \in Nodes |-> IF n = FirstNode THEN "Running" ELSE "Idle" ]
  /\ staged = {}
  /\ handoffFrom = NoNode
  /\ handoffTo = NoNode

Tick ==
  /\ now < MaxTime
  /\ now' = now + 1
  /\ UNCHANGED <<crashed, isolated, active, owner, epoch, lease,
                 vOwner, vEpoch, vLease, st, staged, handoffFrom, handoffTo>>

Crash(n) ==
  /\ n \in Nodes
  /\ n \notin crashed
  /\ n \notin isolated
  /\ crashed' = crashed \cup {n}
  /\ UNCHANGED <<now, isolated, active, owner, epoch, lease,
                 vOwner, vEpoch, vLease, st, staged, handoffFrom, handoffTo>>

Recover(n) ==
  /\ n \in crashed
  /\ crashed' = crashed \ {n}
  /\ UNCHANGED <<now, isolated, active, owner, epoch, lease,
                 vOwner, vEpoch, vLease, st, staged, handoffFrom, handoffTo>>

Isolate(n) ==
  /\ n \in Nodes
  /\ n \notin isolated
  /\ n \notin crashed
  /\ isolated' = isolated \cup {n}
  /\ UNCHANGED <<now, crashed, active, owner, epoch, lease,
                 vOwner, vEpoch, vLease, st, staged, handoffFrom, handoffTo>>

Heal(n) ==
  /\ n \in isolated
  /\ isolated' = isolated \ {n}
  /\ UNCHANGED <<now, crashed, active, owner, epoch, lease,
                 vOwner, vEpoch, vLease, st, staged, handoffFrom, handoffTo>>

(* Read a linearizable snapshot of the control plane. *)
SyncControl(n) ==
  /\ n \in active
  /\ n \notin crashed
  /\ n \notin isolated
  /\ QuorumAvailable(active)
  /\ vOwner' = [vOwner EXCEPT ![n] = owner]
  /\ vEpoch' = [vEpoch EXCEPT ![n] = epoch]
  /\ vLease' = [vLease EXCEPT ![n] = lease]
  /\ UNCHANGED <<now, crashed, isolated, active, owner, epoch, lease,
                 st, staged, handoffFrom, handoffTo>>

(* Owner extends its committed lease through the control plane. *)
RenewLease(n) ==
  /\ n = owner
  /\ n \in active
  /\ n \notin crashed
  /\ n \notin isolated
  /\ QuorumAvailable(active)
  /\ vOwner[n] = owner
  /\ vEpoch[n] = epoch
  /\ lease' = now + LeaseLen
  /\ UNCHANGED <<now, crashed, isolated, active, owner, epoch,
                 vOwner, vEpoch, vLease, st, staged, handoffFrom, handoffTo>>

(* Graceful handoff: start. *)
BeginHandoff(a, b) ==
  /\ a \in Nodes /\ b \in Nodes /\ a # b
  /\ handoffFrom = NoNode
  /\ owner = a
  /\ st[a] = "Running"
  /\ vOwner[a] = a
  /\ vEpoch[a] = epoch
  /\ LeaseValid(a)
  /\ b \in active
  /\ b \notin crashed
  /\ b \notin isolated
  /\ st[b] = "Idle"
  /\ handoffFrom' = a
  /\ handoffTo' = b
  /\ st' = [st EXCEPT ![a] = "Draining"]
  /\ UNCHANGED <<now, crashed, isolated, active, owner, epoch, lease,
                 vOwner, vEpoch, vLease, staged>>

(* Graceful handoff: owner has stopped triggers and frozen the state. *)
FinishDrain(a) ==
  /\ handoffFrom = a
  /\ st[a] = "Draining"
  /\ a \notin crashed
  /\ st' = [st EXCEPT ![a] = "Frozen"]
  /\ UNCHANGED <<now, crashed, isolated, active, owner, epoch, lease,
                 vOwner, vEpoch, vLease, staged, handoffFrom, handoffTo>>

(* Graceful handoff: target staged the received state bundle. *)
StageBundle(b) ==
  /\ handoffFrom # NoNode
  /\ handoffTo = b
  /\ st[handoffFrom] = "Frozen"
  /\ b \in active
  /\ b \notin crashed
  /\ b \notin isolated
  /\ b \notin staged
  /\ staged' = staged \cup {b}
  /\ UNCHANGED <<now, crashed, isolated, active, owner, epoch, lease,
                 vOwner, vEpoch, vLease, st, handoffFrom, handoffTo>>

(* Commit ownership switch via a control-plane majority. *)
CommitHandoff(a, b) ==
  /\ handoffFrom = a
  /\ handoffTo = b
  /\ st[a] = "Frozen"
  /\ b \in staged
  /\ owner = a
  /\ vOwner[b] = a
  /\ vEpoch[b] = epoch
  /\ b \in active
  /\ b \notin crashed
  /\ b \notin isolated
  /\ QuorumAvailable(active)
  /\ epoch < MaxEpoch
  /\ owner' = b
  /\ epoch' = epoch + 1
  /\ lease' = now + LeaseLen
  /\ UNCHANGED <<now, crashed, isolated, active, vOwner, vEpoch, vLease,
                 st, staged, handoffFrom, handoffTo>>

(* New owner activates after observing the committed switch. The control
   plane refreshes the lease at activation so a target that was down past the
   old lease deadline can still recover while the handoff entry blocks any
   competing takeover. *)
Activate(b) ==
  /\ handoffFrom # NoNode
  /\ handoffTo = b
  /\ b \in staged
  /\ owner = b
  /\ b \notin crashed
  /\ b \notin isolated
  /\ QuorumAvailable(active)
  /\ vOwner[b] = b
  /\ vEpoch[b] = epoch
  /\ vLease[b] = lease
  /\ epoch <= MaxEpoch
  /\ lease' = now + LeaseLen
  /\ vLease' = [vLease EXCEPT ![b] = lease']
  /\ st' = [st EXCEPT ![b] = "Running"]
  /\ staged' = staged \ {b}
  /\ handoffFrom' = NoNode
  /\ handoffTo' = NoNode
  /\ UNCHANGED <<now, crashed, isolated, active, owner, epoch,
                 vOwner, vEpoch>>

(* Abort a handoff before Commit. Only allowed after confirming that ownership
   did not move: the frozen owner must have a current control-plane view. *)
ResumeAfterAbort(a) ==
  /\ handoffFrom = a
  /\ st[a] \in {"Draining", "Frozen"}
  /\ owner = a
  /\ vOwner[a] = owner
  /\ vEpoch[a] = epoch
  /\ vLease[a] = lease
  /\ a \notin crashed
  /\ handoffTo # NoNode
  /\ st' = [st EXCEPT ![a] = "Running"]
  /\ staged' = staged \ {handoffTo}
  /\ handoffFrom' = NoNode
  /\ handoffTo' = NoNode
  /\ UNCHANGED <<now, crashed, isolated, active, owner, epoch, lease,
                 vOwner, vEpoch, vLease>>

(* A node that observed a newer owner releases its stale local execution role. *)
ReleaseStale(n) ==
  /\ n \in Nodes
  /\ st[n] \in {"Idle", "Running", "Draining", "Frozen"}
  /\ st[n] # "Idle"
  /\ handoffFrom # n
  /\ vOwner[n] # n
  /\ st' = [st EXCEPT ![n] = "Idle"]
  /\ UNCHANGED <<now, crashed, isolated, active, owner, epoch, lease,
                 vOwner, vEpoch, vLease, staged, handoffFrom, handoffTo>>

(* Failure takeover after the old lease expiry plus skew margin. *)
Takeover(n) ==
  /\ Policy # "Strict"
  /\ handoffFrom = NoNode
  /\ n \in active
  /\ n \notin crashed
  /\ n \notin isolated
  /\ n # owner
  /\ QuorumAvailable(active)
  /\ vOwner[n] = owner
  /\ vEpoch[n] = epoch
  /\ vLease[n] = lease
  (* Earliest control-plane instant at which a fast target clock (+Skew) can
     satisfy local_clock >= lease + 2*Skew. *)
  /\ now >= lease + Skew
  /\ epoch < MaxEpoch
  /\ owner' = n
  /\ epoch' = epoch + 1
  /\ lease' = now + LeaseLen
  /\ UNCHANGED <<now, crashed, isolated, active, vOwner, vEpoch, vLease,
                 st, staged, handoffFrom, handoffTo>>

(* A node that observed committed ownership - including after a failure
   takeover - through a linearizable read may start executing once its view
   matches the committed owner/epoch/lease and the lease is still valid. *)
StartOwner(n) ==
  /\ handoffFrom = NoNode
  /\ n \in active
  /\ n \notin crashed
  /\ n \notin isolated
  /\ owner = n
  /\ vOwner[n] = n
  /\ vEpoch[n] = epoch
  /\ vLease[n] = lease
  /\ LeaseValid(n)
  /\ st[n] # "Running"
  /\ st' = [st EXCEPT ![n] = "Running"]
  /\ UNCHANGED <<now, crashed, isolated, active, owner, epoch, lease,
                 vOwner, vEpoch, vLease, staged, handoffFrom, handoffTo>>

(* Active Membership changes (joint consensus). A graceful leave must be online
   and must not own the instance; the leaving node is removed only after its
   responsibilities have been handed off. *)
RemoveActive(n) ==
  /\ handoffFrom = NoNode
  /\ n \in active
  /\ Cardinality(active) > 1
  /\ n # owner
  /\ n \notin crashed
  /\ n \notin isolated
  /\ QuorumAvailable(active)
  /\ QuorumAvailable(active \ {n})
  /\ active' = active \ {n}
  /\ UNCHANGED <<now, crashed, isolated, owner, epoch, lease,
                 vOwner, vEpoch, vLease, st, staged, handoffFrom, handoffTo>>

AddActive(n) ==
  /\ handoffFrom = NoNode
  /\ n \in Nodes \ active
  /\ n \notin crashed
  /\ n \notin isolated
  /\ QuorumAvailable(active)
  /\ QuorumAvailable(active \cup {n})
  /\ active' = active \cup {n}
  /\ UNCHANGED <<now, crashed, isolated, owner, epoch, lease,
                 vOwner, vEpoch, vLease, st, staged, handoffFrom, handoffTo>>

(* Optimistic policy: an isolated/minority node may start immediately from
   its locally replicated latest state, bumping only its local view/epoch.
   This intentionally relaxes AtMostOneExecutable (see Policy invariant). *)
OptimisticLocalStart(n) ==
  /\ Policy = "Optimistic"
  /\ handoffFrom = NoNode
  /\ n \in active
  /\ n # owner
  /\ n \notin crashed
  /\ (n \in isolated \/ ~QuorumAvailable(active))
  /\ vOwner[n] = owner
  /\ vEpoch[n] = epoch
  /\ vLease[n] = lease
  /\ epoch < MaxEpoch
  /\ vOwner' = [vOwner EXCEPT ![n] = n]
  /\ vEpoch' = [vEpoch EXCEPT ![n] = epoch + 1]
  /\ vLease' = [vLease EXCEPT ![n] = now + LeaseLen]
  /\ st' = [st EXCEPT ![n] = "Running"]
  /\ UNCHANGED <<now, crashed, isolated, active, owner, epoch, lease,
                 staged, handoffFrom, handoffTo>>

Next ==
  \/ Tick
  \/ \E n \in Nodes : Crash(n)
  \/ \E n \in Nodes : Recover(n)
  \/ \E n \in Nodes : Isolate(n)
  \/ \E n \in Nodes : Heal(n)
  \/ \E n \in active : SyncControl(n)
  \/ \E n \in active : RenewLease(n)
  \/ \E a, b \in Nodes : BeginHandoff(a, b)
  \/ \E a \in Nodes : FinishDrain(a)
  \/ \E b \in Nodes : StageBundle(b)
  \/ \E a, b \in Nodes : CommitHandoff(a, b)
  \/ \E b \in Nodes : Activate(b)
  \/ \E n \in active : StartOwner(n)
  \/ \E a \in Nodes : ResumeAfterAbort(a)
  \/ \E n \in Nodes : ReleaseStale(n)
  \/ \E n \in active : Takeover(n)
  \/ \E n \in active : OptimisticLocalStart(n)
  \/ \E n \in active : RemoveActive(n)
  \/ \E n \in Nodes \ active : AddActive(n)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Invariants *)

TypeInvariant ==
  /\ now \in 0..MaxTime
  /\ crashed \subseteq Nodes
  /\ isolated \subseteq Nodes
  /\ active \subseteq Nodes
  /\ active # {}
  /\ owner \in active
  /\ epoch \in 1..MaxEpoch
  /\ lease \in 0..(MaxTime + LeaseLen)
  /\ vOwner \in [Nodes -> Nodes]
  /\ vEpoch \in [Nodes -> 1..MaxEpoch]
  /\ vLease \in [Nodes -> 0..(MaxTime + LeaseLen)]
  /\ staged \subseteq Nodes
  /\ handoffFrom \in NodeOrNone
  /\ handoffTo \in NodeOrNone

OwnerInActive == owner \in active

(* Strict and bounded-lease guarantee at most one executable node. The
   optimistic policy deliberately trades this invariant for availability in
   partitions (local epoch bumps may diverge and are reconciled on heal). *)
AtMostOneExecutable ==
  (Policy # "Optimistic") =>
    (\A a \in Nodes : \A b \in Nodes :
      (a # b) => ~(CanExecute(a) /\ CanExecute(b)))

HandoffWellFormed ==
  /\ (handoffFrom = NoNode) <=> (handoffTo = NoNode)
  /\ (handoffFrom # NoNode) =>
       (handoffFrom \in Nodes /\ handoffTo \in Nodes /\ handoffFrom # handoffTo)
  /\ (handoffFrom # NoNode) =>
       st[handoffFrom] \in {"Draining", "Frozen"}
  /\ (handoffFrom # NoNode) => handoffTo \in active
  /\ (handoffFrom = NoNode) => staged = {}

StagedOnlyTarget ==
  \A s \in staged : handoffTo # NoNode /\ s = handoffTo

LeaseStateWellFormed ==
  /\ (handoffFrom # NoNode /\ st[handoffFrom] = "Frozen") =>
       ~CanExecute(handoffFrom)

=============================================================================
