# Percona ClusterSync for MongoDB

Replicates one source MongoDB cluster into one target cluster: a clone followed by continuous change replication.

MongoDB terms such as namespace, change event, resume token, highwatermark token, cluster time, primary shard, DDL and CRUD keep their meaning from the [MongoDB glossary](https://www.mongodb.com/docs/manual/reference/glossary/) and aren't redefined here. Where a term below reuses a MongoDB word, it names the same idea applied to PCSM; a MongoDB term that would mean something else is avoided, not overloaded.

## Language

### Migration

**Migration**:
One replication between a **source cluster** and a **target cluster** under settings fixed at its start, made of a **forward leg** and possibly a **reverse leg**. It ends when its last leg is finalized or when it is abandoned; starting again begins another migration. A sharded cluster's chunk or range migration is always called that.
_Avoid_: run, sync, job

**Leg**:
One direction of a **migration**, from its start until it is finalized. A migration has one or two.

**Forward leg**:
The first **leg** of a **migration**, from the **original source** to the **original target**, starting with an **initial sync**.

**Reverse leg**:
The optional second **leg** of a **migration**, from the **original target** back to the **original source**, started by a **reversal** without an initial sync. Planned; not current behavior.
_Avoid_: reverse migration, reverse sync

**Source cluster**:
The cluster the current **leg** replicates from: the **original source** in the **forward leg**, the **original target** in the **reverse leg**.

**Target cluster**:
The cluster the current **leg** replicates into: the **original target** in the **forward leg**, the **original source** in the **reverse leg**.

**Original source**:
The cluster that was the **source cluster** when the **migration** started.

**Original target**:
The cluster that was the **target cluster** when the **migration** started.

**Reversal**:
Starting a **migration**'s **reverse leg**, so that **change replication** continues in the other direction without a new **initial sync**. Planned; not current behavior. It does not move application traffic: returning traffic to the **original source** is another **cutover**.
_Avoid_: failback, switchback

### Phases

**Initial sync**:
The first part of the **forward leg**: a **clone** followed by its **catch-up**. It has the shape of a replica set initial sync, applied between clusters; a member's own is always called a replica set initial sync.

**Clone**:
The copy of the collections in a **migration**'s **scope**, with their documents, from the **source cluster** to the **target cluster**, made while the source keeps taking writes. A migration makes one, in its **initial sync**.
_Avoid_: initial clone, collection copy, bulk clone

**Clone inventory**:
The collections and views in the **scope** that the **clone** finds on the **source cluster** at its start: the candidates it copies.

**Clone window**:
The time on the **source cluster** between the start and the finish of the **clone**. Changes made inside it are replayed by the **catch-up** and can be older than what the clone copied.

**Catch-up**:
The part of **change replication** that replays the changes made inside the **clone window**, through its end. Some are older than what the **clone** copied: DDL the clone already reflects is skipped, data changes are applied again and can briefly put an older value back.
_Avoid_: clone event backlog

**Change replication**:
Applying the **source cluster**'s change events to the **target cluster** within a **leg**, in the **forward leg** from the start of the **clone window**. Never the replication inside a replica set.
_Avoid_: replication, change event application, CEA

**Pause**:
Stopping **change replication** on request: accepted at once, complete once queued writes have drained. After a restart or a **PCSM failover** the migration comes back as the last **checkpoint** saved it, so an interrupted pause can return running, and a restored pause doesn't prove the drain finished.

**Finalization**:
Best-effort completion of the target's catalog after **change replication** has stopped: giving eligible indexes their full source definitions and reporting those it could not as **unsuccessful indexes**. Independent of any **cutover**.
_Avoid_: commit

**Unsuccessful index**:
An index **finalization** reports under the reason it was recorded with: failed (the target rejected creating or changing it), incomplete (it was seen building on the source) or inconsistent (it was seen missing on some source shards).

### Switching clusters

**Cutover**:
The planned switch of application traffic from the **source cluster** to the **target cluster**, made once source writes have stopped and the target reflects the source's in-scope data as of that moment.
_Avoid_: switchover, promotion

**Takeover**:
Making the **target cluster** authoritative without the guarantee of a **cutover**: some in-scope changes may not have reached it.
_Avoid_: failover, emergency cutover, promotion

### Namespaces

**Source namespace**:
The name a database or collection has on the **source cluster**.

**Target namespace**:
The name under which a **source namespace** is replicated on the **target cluster**.

**Namespace filter**:
The include and exclude lists that select which namespaces a **migration** replicates, given when it starts and fixed for that migration. It matches names as they are on the **original source**, in both **legs**, never as the **namespace mapping** changes them.

**Scope**:
The source namespaces eligible for replication in a **migration**: those its **namespace filter** selects, plus, under a **failing collision resolution**, **server temporary collections** in the databases it selects collections from, unless explicitly excluded. Writes can still reach names outside it.

**Namespace mapping**:
The one-to-one assignment of **original source** databases to differently named **original target** databases, given when a **migration** starts and fixed for that migration, both **legs** included. Collection names are not changed.
_Avoid_: namespace renaming, rename, remap

**Unmapped database**:
A database the **namespace mapping** does not name. It is replicated under its own name.

**Namespace resolution**:
Deciding, for a **source namespace**, whether a **migration** replicates it and under which **target namespace**.
_Avoid_: reconciliation, translation

**In-scope target database**:
A target database that **namespace resolution** gives to a **migration**. It is in scope whether or not it exists on the target yet. Being in scope does not **claim** it.

### Renames and generations

**Rename**:
A collection rename performed on the **source cluster**. Its two names are the old name and the new name, never the source and target namespace of `renameCollection`. Never a synonym for **namespace mapping**.

**Scope-crossing rename**:
A **rename** whose old and new names fall on different sides of the **scope**: out of scope when the old name is in scope and the new one is not, into scope the other way around.
_Avoid_: cross-filter rename

**Server temporary collection**:
A collection the source server creates under a generated name to build a result, then renames into place: `$out`, `convertToCapped` and a rename across databases use one.
_Avoid_: temp table, staging collection

**Collection generation**:
One collection on the **source cluster** as identified by its UUID. A **rename** within a database keeps the generation, while a rename across databases or moving the database's primary shard can give the collection a new one; a name can hold several generations over time.
_Avoid_: incarnation, version

### Collisions

**Claim**:
What a **migration** keeps as its own: each target database it uses for one of its source databases and, under `failColls`, each collection or view it created. No listing of the target shows a claim: it lives only in the migration's **checkpoint**, and it protects nothing from other writers.
_Avoid_: record, reservation

**Ownership**:
What a **migration** has **claimed** and the target also lists: what another migration's **failing collision resolution** can detect as occupied.

**Occupied target database**:
An **in-scope target database** that the target lists and that the **migration** has not **claimed**. Any collection or view counts, an empty one included; a sharded database that holds nothing is not listed.

**Occupied target collection**:
A collection or view that the target lists under a name the **migration** is about to write to and that is not the one the migration **claimed** under that name. An empty one counts; other collections in the same database never make a name occupied.

**Collision unit**:
The part of the target a **collision resolution** judges as occupied: a whole target database or a single target collection. Each collision resolution has one.
_Avoid_: granularity, level

**Namespace collision**:
A **migration** about to write to an **occupied target database** or an **occupied target collection**, whichever its **collision unit** is.
_Avoid_: conflict

**Collision resolution**:
What a **migration** does on a **namespace collision**, given when the migration starts and fixed for that migration. It never applies to a **mapping collision**.

**Failing collision resolution**:
A **collision resolution** that fails the **migration** when it detects a **namespace collision**, before writing there: `failDbs` or `failColls`.

**Dropping collision resolution**:
A **collision resolution** that drops instead of failing: `dropDbs` drops an **occupied target database** (never `admin`, `config`, `local` or PCSM's own), `dropColls` checks nothing and drops each collection right before copying or recreating it.

**Mapping collision**:
Two source databases of one **migration** that resolve to the same target database at the same time.

**Disownment**:
A **migration** giving up its **claim** on a target database, and under `failColls` on its own collections there, in response to a drop of the source database it was claimed for; not every such drop causes one. It ends the claim, not necessarily the target's contents, and the names can then be claimed again, also for another source database of the migration.
_Avoid_: release

### Progress and restore

**Last replicated time**:
The source cluster time that status reports **change replication** has reached. With nothing left to apply, a highwatermark token can advance it, so it can be ahead of the **resume point**.
_Avoid_: frontier, reported frontier, optime, last replicated optime

**Migration lag**:
The estimated time between the **source cluster**'s current cluster time and the **last replicated time**, or the start of the **clone** before there is one.
_Avoid_: replication lag, lag time

**Catch-up lag**:
The estimated time on the **source cluster** from the **last replicated time** to the end of the **clone window**, while the **catch-up** runs.
_Avoid_: initial sync lag, remaining catch-up lag

**Checkpoint**:
The saved state of a **migration** that a restore rebuilds it from after a restart or a **PCSM failover**: its settings, its progress and its **resume point**. A storage engine checkpoint is always called a WiredTiger checkpoint.
_Avoid_: snapshot, replication checkpoint, recovery data

**Resume point**:
The inclusive source cluster time from which **change replication** can replay without missing a change: everything before it has been handled, anything at it may need replaying. A restore resumes no earlier than it.
_Avoid_: checkpoint time, resume floor, safe floor

**Reset**:
Clearing all of a **PCSM group**'s **lease**, **checkpoint** and instance state while every **PCSM instance** is stopped. It abandons the **migration** and never touches replicated data on the target; clearing only part of that state is a partial reset.

### High availability

**PCSM instance**:
One running PCSM server process. It is called "instance" alone where only PCSM processes are in play, as in HA; a MongoDB server process is a member or node.
_Avoid_: member, node

**PCSM group**:
The **PCSM instances** that compete for one **lease**. Its configured name is only a label.
_Avoid_: group, HA group

**Lease**:
The right to drive migrations for a **PCSM group**, held by at most one of its **PCSM instances** at a time. It expires unless its holder renews it.
_Avoid_: lease ownership

**Lease term**:
A number that orders **tenures** and grows until the next **reset**: once the **checkpoint** is **fenced** at a lease term, checkpoint writes under older ones are rejected. Same idea as a replica set's term.
_Avoid_: term, epoch, generation

**Fence**:
A **tenure** stamping the **checkpoint** with its **lease term** before restoring it, so that later checkpoint writes under older lease terms are rejected. It fences checkpoint writes only, never data writes to the target.
_Avoid_: claim

**ACTIVE**:
The role a **PCSM instance** advertises while its **tenure** is open: it drives the **migration** and, once the restore finishes, accepts lifecycle requests.
_Avoid_: primary, leader

**STANDBY**:
The role every other live **PCSM instance** advertises: it has no open **tenure** and can become **ACTIVE** in a **PCSM failover**.
_Avoid_: secondary, follower, passive

**Tenure**:
One **PCSM instance**'s period as **ACTIVE** under one **lease term**: it opens with a **fence** and a restore of the **checkpoint**, and ends when the instance loses the **lease** or can no longer write the checkpoint. Each tenure rebuilds the **migration** from the checkpoint, never from an earlier tenure's memory.
_Avoid_: epoch, session, demotion

**PCSM failover**:
Another **PCSM instance** becoming **ACTIVE** after the one driving the **migration** fails or loses its **lease**, restoring the migration from the **checkpoint** if there is one; the result can be idle, paused or failed rather than running. Never a replica set failover of the source or target cluster, which bare "failover" always means.
_Avoid_: failover, takeover, promotion
