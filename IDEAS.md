# Ideas

These have not been decided on or planned. What is planned is in [ROADMAP.md](ROADMAP.md).

## Index only the rows that queries use

Every row has a `Partition`, so every row is in the `ByPredicate` index, including those for edges and for the stored versions
of nodes. Queries only use the index to find nodes by type (`HasType`) and by property (`HasProp`). DynamoDB leaves a row out
of an index if it does not have the index's key, so the other rows could be stored without a `Partition`.

- **For:** fewer writes to the index, and less to store. An edge adds at least two rows to it that no query reads. This is from
  reading the code, and has not been measured.
- **To solve:** `ClearAsync` finds what to delete with the index, so would need another way. Reading a row expects it to have a
  `Partition`. Rows that are already stored stay in the index until they are rewritten.

## A partition count for each type

There is one `PartitionCount` for the whole graph, and every ordered query reads every partition. Only types that are written to
often need several.

- **For:** queries of the other types could read one partition instead of all of them.
- **To solve:** the count for a type has to be changed safely, as in
  [step 2 of the roadmap](ROADMAP.md#2-store-the-counts-and-raise-them-safely), so this is best done after it. Types that have
  rows in several partitions can only go back to one once those rows have been rewritten.

## Say in the README how global tables can be used

- **Strong consistency between Regions:** GraphlessDB cannot be used with these tables, as they
  [do not support transactions](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/global-tables-mrsc.html).
- **Eventual consistency between Regions:** transactions only hold
  [in the Region where they were made](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis.html).
  So a graph should only be written to in one Region, and a reader in another can see part of a change.
