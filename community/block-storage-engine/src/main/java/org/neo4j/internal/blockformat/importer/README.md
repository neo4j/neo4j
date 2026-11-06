# Import
Some design goals that the importer follows:
* Use only the configured number of worker threads even when set to 0 (possible to import on a single thread).
  This is not 100% true when importer is configured with its own page cache since the page cache used some threads.
* Should work on low memory restriction although it will be significantly slower as it needs to write to disk.
  No native heap is needed to be configured only page cache. The JVM heap is not heavily used by the importer,
  so it needs to be reasonable sized to allow for the page cache to grow big enough and provide room for some
  smaller caches. This means that the page cache is heavily used.

## Importing nodes
Node import is optimized around the case where new sequential nodes ids are generated. This is efficient to write since
all the worker threads will append to the x1 store. Commands for creating nodes are generated right upon when they
are read from the input. Empty placeholder for relationships for the node are also written at this time.

The case where ids are 1-1 mapped from the input and the input is not ordered by the id will cause a lot of disk random access.

Label count store and label token index are updated while importing, no separate scan. A small cache per thread is kept for this to
avoid too frequent writes.

The complex part of node import is to provide a way for the relationship import to reference the imported
nodes by input id, so the node import needs to provide this mapping from node input id to the new id assigned
during node import.

### Mapping node input names to new ids
The node identity used in the input will be referred to as input id.
The input id can either be an integer or a string (or special case actual where no mapping is needed and
the following description is not relevant).

Mapping is done by calculating a hash of the input id. The size of the hash is explicitly configured or
based on an estimation of the number of nodes in the input. The size of the hash has impact on memory
usage and the time it takes to perform lookups. A hash with many bits might waste memory, a hash with
few bits will have a large number of collisions and therefore slower lookup.

The hash is used as offset into a page cache backed file. This file should optimally never be written
to disk if there is enough memory for the page cache. If the file needs to be written and the size of
hash in bits is big the file might be really big.

Given nodes imported in this order (node id column is not part of the input data):

|Input id| Hash | Node id|
|--------|------|--------|
|   a    |  1   |   0    |
|   b    |  2   |   1    |
|   c    |  2   |   2    |
|   d    |  2   |   3    |

Here are the hashes for the nodes that either has a node id or points to the last collision.

|Hash |Node or pointer |
|-----|----------------|
|  0  |                |
|  1  | Node id: 0     |
|  2  | Collisions: 2  |

List of nodes with hash collisions:

|Offset|Pointer|NodeId|
|------|-------|------|
|   0  |       |   1  | b
|   1  |   0   |   2  | c
|   2  |   1   |   3  | d

When input id is integer:

|Node id|Input id|
|-------|--------|
|   0   |   a    |
|   1   |   b    |
|   2   |   c    |
|   3   |   d    |

When input id is string the above points to yet another page cache backed file that contains the strings.

When all nodes has been put into this structure the resolve phase begins. During this phase duplicates
are detected and structures are made more efficient for look ups needed during relationships import.
Resolve is done by looping over all hashes and for each hash that has collisions the node ids for that
hash are collected. Then the input ids for all nodes are collected, sorted and checked for duplicates.
The collisions left after removing the duplicates are encoded to a more memory efficient blob. This
format will differ depending on input ids are strings or integers.

The hash file that previously referred to node ids (when there were no collision) or to a linked list
of collisions will now instead refer to node id or the blob containing all the collisions:

|Hash |Node or pointer |
|-----|----------------|
|  0  |                |
|  1  | Node id: 0     |
|  2  | Collisions: 0  |

Encoded collisions

|Offset|  Blob |
|------|-------|
|   0  | b,c,d |

Encoding of integer input ids is not lossy but the encoded string blob is lossy, only the information
needed to distinguish known input ids from each other are kept to keep the blob as small as possible.

If a relationship refer to a node that was not imported and the hash for that input id has a valid entry
there is a chance of picking the wrong node. To make sure this does not happen the page cache backed
file used during node import that maps node ids to input ids can be kept during relationship import and
upon every map from input id to node id that map needs to be double checked. This can be turned off in
cases where the user is really sure that relationships never refer to invalid nodes. This is a lot faster
and saves a lot of page cache memory.

## Importing Relationships
Relationships are written at both nodes (or one in case of loops) that is part of the relationship. So
when a relationship is read from the input its properties are serialized and the relationship should be 
merged with other relationships on both the outgoing and incoming nodes. This means that a read, parse,
merge and write cycle needs to be done on each node. The involved nodes can be very far from each other 
physically in the file which means there is a risk of a lot of page cache misses. Also revisiting a node
to parse and merge relationships over and over again means that some other approach than to directly
write the relationships needs to be taken.

The approach to importing relationships is to collect as many relationships as possible per node and write
them at the same time and do that ordered by node id so that the page cache is not hit randomly.

### Collecting relationships 
When reading relationships from the input source the following is done:

* Enocde properties to a buffer. Big properties are collected and batched to storage when limit reached.
  This limit is in number of big properties per worker thread, currently set to 100. These are allocated
  on Java heap.
* Generate relationship id for the relationship
* Encode the relationship id, properties and relationship type into a buffer and write this to a page
   cache backed file.
* For the source node of the relationship a linked list of relationships are built by linking to the previous
  relationship. Each relationship entry to its shared information created above.
* Same thing for the target node as above.

Given relationships imported in this order: 

| Source | Target | Type | Prop A | Relationship id|
|--------|--------|------|--------|----------------|
| A->0   |  B->1  |  t1  |  123   |       r0       |
| A->0   |  C->2  |  t2  |  456   |       r1       |

Note that the relationship id is not actually part of input.
The source and target nodes are identied by input ids and mapped to the new node id (input id -> node id).

View of the data that is shared between both nodes involved in a relationship. The data is encoded to take
as little space as possible in memory (or on disk when out low on memory).

| Offset | Relationship id | Properties | Type |
|--------|-----------------|------------|------|
|   0    |       r0        |   123      |  t1  |
|  10    |       r1        |   456      |  t2  |


Each relationship will result in two entries here (except loops where one is enough). Here is the
data about the relationship that is unique per involved node. A pointer is kept to the shared data.
Also a pointer is kept to previous relationship for the same node, which will result in a linked
list of relationships per node. The data is encoded into a buffer for space efficiency.

| Offset | Other node id | Direction | Pointer to shared | Previous |
|--------|---------------|-----------|-------------------|----------|
|   0    |       1       |   out     |       0           |    -     |
|   4    |       0       |    in     |       0           |    -     |
|   8    |       2       |   out     |      10           |    0     |
|  13    |       0       |    in     |      10           |    -     |


A pointer to the last relationship is kept per node to be able to collect the relationships later
on. Also a counter is kept per node on how many relationships that has been collected and a flag
that indicates if that counter has flipped at least once.

| Node id | Pointer | Counter | Flipped |
|---------|---------|---------|---------|
|  A->0   |    8    |    2    |  false  |
|  B->1   |    4    |    1    |  false  |
|  C->2   |   13    |    1    |  false  |

### Applying relationships

The collected relationships are applied per node, so a worker thread traverses the linked list of relationships
for a specific node, generates the command to apply to stores and applies that to the stores. If there are
multiple workers, each worker has its own range of node ids to work on and applying is done in parallel.

During collection phase the amount of memory used in the page cache is estimated and compared to how much memory
the page cache is configured for and when the estimation indicates that the page cache is full the importer stops
collecting and instead starts applying what it got. After applying the page cache files are closed and removed and
hopefully they were never written to disk.

Applying relationships is done when:
1. All relationships has been collected and sorted OR
2. Memory has been filled up with the collected relationships OR
   More collecting needs to be done after applying all the collected relationships.
3. The counter for a node has reached its max value (flipping) during collection phase.
   In this case only the relationships for the node is applied. For dense nodes this will happen quite a lot.
   The reason for applying when a certain count is reached is to keep the amount of work per node somewhat even
   to avoid one thread having to do a lot of work and all other threads just waiting. It also makes sure that
   commands for applying is not unreasonable big.
