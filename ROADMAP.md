# Roadmap

## Raise the partition count automatically

`PartitionCount` spreads the rows of the `ByPredicate` index over several partition keys, so that DynamoDB can take more
writes to it. It is set by hand, and nothing supports changing it while a graph is in use:

- Raising it is only safe if every process changes at once. A process with the old count does not find what is written to
  the new partitions.
- Lowering it hides the nodes in the partitions that were removed, until they are next updated.

The aim is for the library to raise the count itself when DynamoDB says that the index is too busy. Each step below is a
pull request of its own, and they are done in this order.

| Step | Status |
| --- | --- |
| [1. Retry throttled mutations](#1-retry-throttled-mutations) | Not started |
| [2. Store the counts, and raise them safely](#2-store-the-counts-and-raise-them-safely) | Not started |
| [3. Move to version 4 of the AWS SDK](#3-move-to-version-4-of-the-aws-sdk) | Not started |
| [4. Raise the count when writes are throttled](#4-raise-the-count-when-writes-are-throttled) | Not started |

### 1. Retry throttled mutations

DynamoDB can report throttling as `ThrottlingException`, for example for on-demand tables. Version 3.7.500 of the SDK has no
class for it, so it arrives as an `AmazonDynamoDBException` with that error code. `AmazonDynamoDBRDFTripleStore` does not
handle it, so `MutateAsync` fails instead of trying again for up to a minute.

Done when:

- A test reproduces it, and it is in [BUGS.md](src/Verification/BUGS.md).
- Every request that the store makes turns it into `GraphlessDBThroughputExceededException`.

### 2. Store the counts, and raise them safely

The table holds two counts: how many partitions to read, and how many to write to. Each process keeps a copy for a short
time, such as 30 seconds. To raise the count:

1. One process raises the read count, with a conditional write so that two cannot both do it.
2. It waits until every older copy has expired. A process that cannot refresh its copy stops using the index.
3. It raises the write count.

So no process writes to a partition that another does not read. If the process stops part of the way through, another
starts the wait again and finishes. Rows that are already stored are still found, and move when they are next updated.

At this step the count is only raised when asked for. Every process must have this version of the library first.

Done when:

- A TLA+ specification shows that no row is missed, including when processes stop or are slow, and recorded runs of the
  code are checked against it.
- The in-memory and file stores behave in the same way.
- `ClearAsync` clears every partition, and leaves the counts.
- Lowering the count is refused.

### 3. Move to version 4 of the AWS SDK

[Support for version 3 ended on 1 June 2026](https://aws.amazon.com/blogs/devops/announcing-the-end-of-support-for-the-aws-sdk-for-net-v3/).
Step 4 also needs the reason for throttling, which version 3.7.500 does not give.

What [changes in version 4](https://docs.aws.amazon.com/sdk-for-net/v4/developer-guide/net-dg-v4.html) and affects this code:

- Collections in requests and responses are null by default. `AmazonDynamoDBRDFTripleIntegrityChecker` would fail on its last
  page, and everywhere else that reads a response needs checking.
- Numbers and booleans in requests and responses can be null.
- The default way of retrying is different.

Done when every test and check passes with version 4, including those against DynamoDB Local.

### 4. Raise the count when writes are throttled

The count is doubled, up to a maximum that is set in the options, when all of these are true:

- The reason is `IndexWriteKeyRangeThroughputExceeded`. More partitions do not help reads, as every ordered query reads all of
  them.
- Several nodes are affected. The type and property rows of one node are all in one partition, so more partitions do not help
  if one node is busy.
- It has continued for some time, such as a few minutes. Retrying is enough for a short spike.
- Enough time has passed since the count was last raised. Only new and updated rows move, and DynamoDB needs time to split
  the index.

It is off by default, and never lowers the count. Raising the count is permanent, and makes every ordered query read more.

It can also only report, and log what it would have done. DynamoDB Local cannot show whether the timings suit real traffic, so
this is used on AWS before the count is raised automatically there.

Done when:

- Tests with simulated throttling cover each rule.
- It has been run on AWS in the mode that only reports, and the timings have been set from what that showed.
