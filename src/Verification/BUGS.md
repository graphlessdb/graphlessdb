# Bugs found by formal verification

Every bug found while verifying GraphlessDB with Dafny and TLA+, whether by a proof or by
reading the code closely enough to model it. Add new bugs at the end, and keep
the numbers stable, because tests refer to them.

| # | Bug | Impact | Found by | Status |
| --- | --- | --- | --- | --- |
| 1 | [Write applied after rollback](#1-write-applied-after-rollback) | Data corruption | Modelling, confirmed by Dafny | Fixed 2026-12-23 |
| 2 | [Write applied during rollback survives](#2-write-applied-during-rollback-survives) | Data corruption | Modelling, confirmed by Dafny | Fixed 2026-12-23 |
| 3 | [Slow rollback overwrites another transaction](#3-slow-rollback-overwrites-another-transaction) | Data corruption | Modelling, confirmed by Dafny | Fixed 2026-12-23 |
| 4 | [Rollback fails after a lock conflict](#4-rollback-fails-after-a-lock-conflict) | Error, locks held for longer | Reading the code | Fixed 2026-12-23 |
| 5 | [Housekeeping always fails](#5-housekeeping-always-fails) | Abandoned transactions are never cleaned up | Reading the code | Fixed 2026-12-23 |
| 6 | [Crash after backup prevents commit](#6-crash-after-backup-prevents-commit) | Transaction can only be rolled back | Reading the code | Fixed 2026-12-23 |
| 7 | [Finished transaction can take a lock](#7-finished-transaction-can-take-a-lock) | Item can stay locked | Dafny | Fixed 2026-12-23 |
| 8 | [Finished transactions are mistaken for errors](#8-finished-transactions-are-mistaken-for-errors) | Failed writes, misleading results | Testing the fix for bug 5 | Fixed 2026-12-23 |
| 9 | [File store pages in the wrong order](#9-file-store-pages-in-the-wrong-order) | Results repeated or missed | Investigating a flaky test | Fixed 2026-12-23 |
| 10 | [File store pages backwards from the wrong end](#10-file-store-pages-backwards-from-the-wrong-end) | Wrong results | Reading the code | Fixed 2026-12-23 |
| 11 | [Condition checks ignored or refused](#11-condition-checks-ignored-or-refused) | Writes that should fail succeed, and the reverse | Reading the code | Fixed 2026-12-23 |
| 12 | [An OR in a condition bypasses locks](#12-an-or-in-a-condition-bypasses-locks) | Isolation lost | Reading the code | Fixed 2026-12-23 |
| 13 | [Quick writes never resolve conflicts](#13-quick-writes-never-resolve-conflicts) | Writes fail until housekeeping runs | Testing the fix for bug 12 | Fixed 2026-12-23 |
| 14 | [Condition checks refused in large writes](#14-condition-checks-refused-in-large-writes) | Valid writes fail | Reading the code | Fixed 2026-12-23 |
| 15 | [In-memory writes are not all or nothing](#15-in-memory-writes-are-not-all-or-nothing) | Half a failed write is kept | Comparing with DynamoDB | Fixed 2026-12-23 |
| 16 | [In-memory backward queries miss an item](#16-in-memory-backward-queries-miss-an-item) | Missing results, or a crash | Comparing with DynamoDB | Fixed 2026-12-23 |
| 17 | [In-memory deletes corrupt the index](#17-in-memory-deletes-corrupt-the-index) | Queries miss an item or crash | Reading the code | Fixed 2026-12-23 |
| 18 | [Failed conditions raise the wrong error](#18-failed-conditions-raise-the-wrong-error) | Conflicts not retried in tests | Comparing with DynamoDB | Fixed 2026-12-23 |
| 19 | [Queries never finish if the last page is full](#19-queries-never-finish-if-the-last-page-is-full) | Endless loop on DynamoDB | Making the in-memory store match DynamoDB | Fixed 2026-12-23 |
| 20 | [File store writes are not all or nothing](#20-file-store-writes-are-not-all-or-nothing) | Half a failed write is kept | Reading the code | Fixed 2026-12-23 |
| 21 | [Batch reads return the wrong item](#21-batch-reads-return-the-wrong-item) | Wrong value, or an error | Reading the code | Fixed 2026-12-23 |
| 22 | [Reading two items locked by one transaction fails](#22-reading-two-items-locked-by-one-transaction-fails) | Error | Reading the code | Fixed 2026-12-23 |
| 23 | [Reads fail if a transaction finishes meanwhile](#23-reads-fail-if-a-transaction-finishes-meanwhile) | Error | Reading the code | Fixed 2026-12-23 |
| 24 | [Items locked only for reading cannot be read](#24-items-locked-only-for-reading-cannot-be-read) | Error until the transaction ends | Reading the code | Fixed 2026-12-23 |
| 25 | [Projections ignored for locked items](#25-projections-ignored-for-locked-items) | Extra attributes returned | Reading the code | Fixed 2026-12-23 |
| 26 | [Deleted items can still be read after the commit](#26-deleted-items-can-still-be-read-after-the-commit) | Isolation lost | Dafny | Fixed 2026-12-23 |
| 27 | [Transactional reads can see half a transaction](#27-transactional-reads-can-see-half-a-transaction) | Isolation lost | Modelling | Fixed 2026-12-23 |
| 28 | [Uncommitted transactional reads return internal attributes](#28-uncommitted-transactional-reads-return-internal-attributes) | Internal data exposed | Reading the code | Fixed 2026-12-23 |
| 29 | [Batch reads differ from DynamoDB](#29-batch-reads-differ-from-dynamodb) | Empty items, failed retries | Reading the code | Fixed 2026-12-23 |
| 30 | [Late backup saves another transaction's value](#30-late-backup-saves-another-transactions-value) | Backup never deleted, wrong value read | Dafny | Fixed 2026-12-23 |
| 31 | [Commits can leave out writes](#31-commits-can-leave-out-writes) | Part of a transaction is lost | Dafny | Fixed 2026-12-23 |
| 32 | [Second write to an item blocks the transaction](#32-second-write-to-an-item-blocks-the-transaction) | Items stay locked for good | Reading the code | Fixed 2026-12-23 |
| 33 | [Transaction cannot continue after reading its own write](#33-transaction-cannot-continue-after-reading-its-own-write) | Error, transaction lost | Reading the code | Fixed 2026-12-23 |
| 34 | [Rollback fails for some types of value](#34-rollback-fails-for-some-types-of-value) | Items stay locked | Reading the code | Fixed 2026-12-23 |
| 35 | [Stored requests lose some values](#35-stored-requests-lose-some-values) | Wrong or failed writes by other processes | Reading the code | Fixed 2026-12-23 |
| 36 | [Conditions on deletes are ignored](#36-conditions-on-deletes-are-ignored) | Items deleted that should not be | Reading the code | Fixed 2026-12-23 |
| 37 | [An OR in a condition bypasses the lock in transactions](#37-an-or-in-a-condition-bypasses-the-lock-in-transactions) | Isolation lost | Reading the code | Fixed 2026-12-23 |
| 38 | [Conditions see the lock on a missing item](#38-conditions-see-the-lock-on-a-missing-item) | Writes that should succeed fail, and the reverse | Reading the code | Fixed 2026-12-23 |
| 39 | [Some updates fail in transactions](#39-some-updates-fail-in-transactions) | Valid writes fail | Reading the code | Fixed 2026-12-23 |
| 40 | [The caller's requests are changed](#40-the-callers-requests-are-changed) | Failure if a request is used again | Reading the code | Fixed 2026-12-23 |
| 41 | [Another process cannot commit some requests](#41-another-process-cannot-commit-some-requests) | Transaction can only be rolled back, or wrong values returned | Reading the code | Fixed 2026-12-23 |
| 42 | [Some key names cannot be used](#42-some-key-names-cannot-be-used) | Error | Reading the code | Fixed 2026-12-23 |
| 43 | [Quick transactions drop their token](#43-quick-transactions-drop-their-token) | A retried write may be applied twice | Reading the code | Fixed 2026-12-23 |
| 44 | [Checked item that is missing can be read](#44-checked-item-that-is-missing-can-be-read) | Item returned that does not exist | Reading the code | Fixed 2026-12-23 |
| 45 | [Unsupported return values are refused too late](#45-unsupported-return-values-are-refused-too-late) | Write is made despite the error | Reading the code | Fixed 2026-12-23 |
| 46 | [Housekeeping sees only part of the table](#46-housekeeping-sees-only-part-of-the-table) | Abandoned transactions are never cleaned up | Reading the code | Fixed 2026-12-23 |
| 47 | [Reads in a transaction can be out of date](#47-reads-in-a-transaction-can-be-out-of-date) | Stale value read | Reading the code | Fixed 2026-12-23 |
| 48 | [File store increments ignore their condition](#48-file-store-increments-ignore-their-condition) | Lost update | Reading the code | Fixed 2026-12-23 |
| 49 | [File store ignores DisableTransaction](#49-file-store-ignores-disabletransaction) | Valid deletes fail | Reading the code | Fixed 2026-12-23 |
| 50 | [File store scans never end](#50-file-store-scans-never-end) | Endless loop | Reading the code | Fixed 2026-12-23 |
| 51 | [File store restarts if the last item is deleted](#51-file-store-restarts-if-the-last-item-is-deleted) | Results repeated | Reading the code | Fixed 2026-12-23 |
| 52 | [File store finds items by their old partition](#52-file-store-finds-items-by-their-old-partition) | Wrong results | Reading the code | Fixed 2026-12-23 |
| 53 | [File store loses what it cannot read](#53-file-store-loses-what-it-cannot-read) | Data loss | Reading the code | Fixed 2026-12-23 |
| 54 | [DynamoDB store ignores the edges version given](#54-dynamodb-store-ignores-the-edges-version-given) | Wrong version, or an error | Planning | Fixed 2026-12-23 |
| 55 | [Deletes can be left undone](#55-deletes-can-be-left-undone) | Items kept without an error | Reading the code | Fixed 2026-12-23 |
| 56 | [Some batch reads fail](#56-some-batch-reads-fail) | Error | Reading the code | Fixed 2026-12-23 |
| 57 | [DynamoDB store pages can be short or empty](#57-dynamodb-store-pages-can-be-short-or-empty) | Queries fail | Planning | Fixed 2026-12-23 |
| 58 | [Failed writes keep failing with the cache](#58-failed-writes-keep-failing-with-the-cache) | Retries fail | Reading the code | Fixed 2026-12-23 |
| 59 | [Cached queries go back in time](#59-cached-queries-go-back-in-time) | Stale results | Reading the code | Fixed 2026-12-23 |
| 60 | [Slow read hides a later write](#60-slow-read-hides-a-later-write) | Stale value read | Modelling | Fixed 2026-12-23 |
| 61 | [Integrity check fails during transactions](#61-integrity-check-fails-during-transactions) | Error | Reading the code | Fixed 2026-12-23 |
| 62 | [Empty values cannot be stored](#62-empty-values-cannot-be-stored) | Error | Testing | Fixed 2026-12-23 |
| 63 | [In-memory store reports a different error](#63-in-memory-store-reports-a-different-error) | Tests see the wrong error | Comparing with DynamoDB | Fixed 2026-12-23 |
| 64 | [File store accepts invalid requests](#64-file-store-accepts-invalid-requests) | Errors missed in tests | Comparing the stores | Fixed 2026-12-23 |
| 65 | [Clearing a graph clears others](#65-clearing-a-graph-clears-others) | Data loss | Reading the code | Fixed 2026-12-23 |
| 66 | [In-and-out queries return only in-edges](#66-in-and-out-queries-return-only-in-edges) | Missing results | Reading the code | Fixed 2026-12-23 |
| 67 | [Paging back from a cursor is wrong](#67-paging-back-from-a-cursor-is-wrong) | Wrong results | Reading the code | Fixed 2026-12-23 |
| 68 | [Second page of all edge types fails](#68-second-page-of-all-edge-types-fails) | Error | Reading the code | Fixed 2026-12-23 |
| 69 | [Overlapping values repeat results](#69-overlapping-values-repeat-results) | Results repeated | Reading the code | Fixed 2026-12-23 |
| 70 | [Text with a # cannot be saved](#70-text-with-a--cannot-be-saved) | Error | Reading the code | Fixed 2026-12-23 |
| 71 | [Long values are not found](#71-long-values-are-not-found) | Missing results | Reading the code | Fixed 2026-12-23 |
| 72 | [Shortening splits a character](#72-shortening-splits-a-character) | Error on DynamoDB | Reading the code | Fixed 2026-12-23 |
| 73 | [Some characters are out of order](#73-some-characters-are-out-of-order) | Results repeated or missed | Modelling | Fixed 2026-12-23 |
| 74 | [Edges of busy nodes cannot be updated](#74-edges-of-busy-nodes-cannot-be-updated) | Error, or old rows kept | Planning | Fixed 2026-12-23 |
| 75 | [Deletes leave property rows](#75-deletes-leave-property-rows) | Deleted items found by queries | Reading the code | Fixed 2026-12-23 |
| 76 | [Changes after 100 characters are lost](#76-changes-after-100-characters-are-lost) | Wrong value stored | Reading the code | Fixed 2026-12-23 |
| 77 | [Different writes share a token](#77-different-writes-share-a-token) | Writes silently lost | Reading the code | Fixed 2026-12-23 |
| 78 | [Cursors lose children](#78-cursors-lose-children) | Wrong position | Reading the code | Fixed 2026-12-23 |
| 79 | [Ids cannot contain a #](#79-ids-cannot-contain-a-) | Error | Reading the code | Fixed 2026-12-23 |
| 80 | [Old versions are not recognised](#80-old-versions-are-not-recognised) | Wrong result | Reading the code | Fixed 2026-12-23 |
| 81 | [Shortened results say there are no more](#81-shortened-results-say-there-are-no-more) | Missing results | Reading the code | Fixed 2026-12-23 |
| 82 | [Some numbers are out of order](#82-some-numbers-are-out-of-order) | Wrong order, missed results | Modelling | Fixed 2026-12-23 |
| 83 | [Edge can be added to a node being deleted](#83-edge-can-be-added-to-a-node-being-deleted) | Edge without a node | Modelling | Fixed 2026-12-23 |
| 84 | [Edge cannot be deleted twice in a second](#84-edge-cannot-be-deleted-twice-in-a-second) | Error | Reading the code | Fixed 2026-12-23 |
| 85 | [Concurrent edge updates damage the index](#85-concurrent-edge-updates-damage-the-index) | Wrong query results | Modelling | Fixed 2026-12-23 |
| 86 | [Node with edges can be deleted](#86-node-with-edges-can-be-deleted) | Edge without a node | Modelling | Fixed 2026-12-23 |
| 87 | [Deleted node breaks queries](#87-deleted-node-breaks-queries) | Error | Reading the code | Fixed 2026-12-23 |
| 88 | [Equals finds longer values](#88-equals-finds-longer-values) | Wrong results | Reading the code | Fixed 2026-12-23 |
| 89 | [Events are lost if a handler fails](#89-events-are-lost-if-a-handler-fails) | Events lost | Planning | Fixed 2026-12-23 |
| 90 | [Edge filters are ignored](#90-edge-filters-are-ignored) | Wrong results | Random queries | Fixed 2026-12-23 |
| 91 | [Less than means greater than](#91-less-than-means-greater-than) | Wrong results | Reading the code | Fixed 2026-12-23 |
| 92 | [Filters and results sort text differently](#92-filters-and-results-sort-text-differently) | Wrong results | Reading the code | Fixed 2026-12-23 |
| 93 | [Where can loop for ever](#93-where-can-loop-for-ever) | Endless loop | Random queries | Fixed 2026-12-23 |
| 94 | [Where reads inconsistently](#94-where-reads-inconsistently) | Out of date results | Reading the code | Fixed 2026-12-23 |
| 95 | [Single counts the wrong items](#95-single-counts-the-wrong-items) | Wrong result, or an error | Random queries | Fixed 2026-12-23 |
| 96 | [Paging edges of several nodes fails](#96-paging-edges-of-several-nodes-fails) | Error | Random queries | Fixed 2026-12-23 |
| 97 | [Nodes at both ends of edges are missed](#97-nodes-at-both-ends-of-edges-are-missed) | Missing or repeated results | Random queries | Fixed 2026-12-23 |
| 98 | [Pages cannot be read backward](#98-pages-cannot-be-read-backward) | Error | Random queries | Fixed 2026-12-23 |
| 99 | [Zip fails if a side is empty](#99-zip-fails-if-a-side-is-empty) | Error | Random queries | Fixed 2026-12-23 |
| 100 | [Empty next pages, and short pages](#100-empty-next-pages-and-short-pages) | Misleading results | Random queries | Fixed 2026-12-23 |
| 101 | [Missing edge is waited for](#101-missing-edge-is-waited-for) | Endless retry | Reading the code | Fixed 2026-12-23 |
| 102 | [Deleted edge stops queries](#102-deleted-edge-stops-queries) | Endless retry | Reading the code | Fixed 2026-12-23 |
| 103 | [Node filter looks at 25 edges](#103-node-filter-looks-at-25-edges) | Wrong results | Reading the code | Fixed 2026-12-23 |
| 104 | [Filter fails if a node was deleted](#104-filter-fails-if-a-node-was-deleted) | Error | Reading the code | Fixed 2026-12-23 |
| 105 | [Unsupported node filter is ignored](#105-unsupported-node-filter-is-ignored) | Wrong results | Reading the code | Fixed 2026-12-23 |
| 106 | [Unsupported order finds nothing](#106-unsupported-order-finds-nothing) | Missing results | Reading the code | Fixed 2026-12-23 |
| 107 | [Page size is ignored](#107-page-size-is-ignored) | More reads than asked for | Reading the code | Fixed 2026-12-23 |
| 108 | [Generated filters name the wrong edge](#108-generated-filters-name-the-wrong-edge) | Wrong results | Testing the fix for bug 103 | Fixed 2026-12-23 |
| 109 | [Different trees compare as equal](#109-different-trees-compare-as-equal) | Wrong comparisons of queries and cursors | Reading the code | Fixed 2026-12-24 |
| 110 | [Zip fails if its queries share a part](#110-zip-fails-if-its-queries-share-a-part) | Error | Modelling | Fixed 2026-12-24 |
| 111 | [Trees accept edges that are not a tree](#111-trees-accept-edges-that-are-not-a-tree) | Later errors, or a walk that never ends | Modelling | Fixed 2026-12-24 |
| 112 | [Equal dictionaries can be unequal](#112-equal-dictionaries-can-be-unequal) | Item not recognised, very rarely | Reading the code | Fixed 2026-12-24 |
| 113 | [Empty tree with number keys has a root](#113-empty-tree-with-number-keys-has-a-root) | Error | Reading the code | Fixed 2026-12-24 |
| 114 | [Edges cannot have enum properties](#114-edges-cannot-have-enum-properties) | Generated code does not compile | Checking the generated code | Fixed 2026-12-24 |
| 115 | [Some namespaces do not work](#115-some-namespaces-do-not-work) | Nothing generated, or code that does not compile | Reading the code | Fixed 2026-12-24 |
| 116 | [Full name of the attribute is ignored](#116-full-name-of-the-attribute-is-ignored) | Nothing generated, with no message | Reading the code | Fixed 2026-12-24 |
| 117 | [Same name twice stops generation](#117-same-name-twice-stops-generation) | Nothing generated | Reading the code | Fixed 2026-12-24 |
| 118 | [Blank lines in a schema](#118-blank-lines-in-a-schema) | Nothing generated, or an enum with an empty value | Reading the code | Fixed 2026-12-24 |
| 119 | [Incomplete schemas are accepted](#119-incomplete-schemas-are-accepted) | Entities missing, with no message | Reading the code | Fixed 2026-12-24 |
| 120 | [Names used twice are not reported](#120-names-used-twice-are-not-reported) | Unclear errors | Reading the code | Fixed 2026-12-24 |
| 121 | [Node without CreatedAt does not compile](#121-node-without-createdat-does-not-compile) | Unclear errors | Checking the generated code | Fixed 2026-12-24 |
| 122 | [Committed writes are reported as failed](#122-committed-writes-are-reported-as-failed) | Large writes made twice, or thought lost | TLC | Fixed 2026-12-24 |
| 123 | [Finished write is reported as failed if removed](#123-finished-write-is-reported-as-failed-if-removed) | As 122, but rare | TLC | Fixed 2026-12-24 |
| 124 | [Large writes can block each other for ever](#124-large-writes-can-block-each-other-for-ever) | Writes that never succeed | TLC | Fixed 2026-12-24 |
| 125 | [Reads fail if an item is being written](#125-reads-fail-if-an-item-is-being-written) | Error when busy | Modelling for TLA+ | Fixed 2026-12-24 |
| 126 | [Finishing a transaction sets its date back](#126-finishing-a-transaction-sets-its-date-back) | Transactions removed too soon | Modelling for TLA+ | Fixed 2026-12-24 |
| 127 | [Write rolled back by another process is not retried](#127-write-rolled-back-by-another-process-is-not-retried) | Error when busy | Modelling for TLA+ | Fixed 2026-12-24 |
| 128 | [Queries miss writes made in the same scope](#128-queries-miss-writes-made-in-the-same-scope) | Out of date results | Reading the code, confirmed by TLC | Fixed 2026-12-24 |
| 129 | [Scopes go back in time on DynamoDB](#129-scopes-go-back-in-time-on-dynamodb) | Out of date results | Modelling for TLA+ | Fixed 2026-12-24 |
| 130 | [Consistent query by type returns old nodes](#130-consistent-query-by-type-returns-old-nodes) | Out of date or deleted nodes | Reading the code, confirmed by TLC | Fixed 2026-12-24 |
| 131 | [Queries by property trust an old index](#131-queries-by-property-trust-an-old-index) | Nodes that do not match, or found twice | TLC | Fixed 2026-12-24 |
| 132 | [Events are handled out of order](#132-events-are-handled-out-of-order) | Handlers see changes in the wrong order | Modelling for TLA+ | Fixed 2026-12-24 |
| 133 | [Backups are left behind for ever](#133-backups-are-left-behind-for-ever) | Old values of items kept, storage never freed | Comparing recorded runs with TLA+ | Fixed 2026-12-24 |
| 134 | [Reasons are for the wrong items](#134-reasons-are-for-the-wrong-items) | Wrong item reported, and logged by the store | Reading the code to extend the TLA+ model | Fixed 2026-12-24 |
| 135 | [Failed conditions return our own attributes](#135-failed-conditions-return-our-own-attributes) | Internal data shown, missing items look as if they exist | Reading the code to extend the TLA+ model | Fixed 2026-12-24 |
| 136 | [A lost lock is reported as a failed condition](#136-a-lost-lock-is-reported-as-a-failed-condition) | Wrong error, although the condition was true | Reading the code to extend the TLA+ model | Fixed 2026-12-24 |
| 137 | [Committed delete is undone](#137-committed-delete-is-undone) | Lost write | Reading the code to extend the TLA+ model | Fixed 2026-12-24 |
| 138 | [A read without its lock returns uncommitted data](#138-a-read-without-its-lock-returns-uncommitted-data) | Wrong value | Reading the code to extend the TLA+ model | Fixed 2026-12-24 |
| 139 | [A leftover lock is reported as a failed condition](#139-a-leftover-lock-is-reported-as-a-failed-condition) | Wrong error, although no condition was given | A recorded run that `Transactions.tla` does not allow | Fixed 2026-12-24 |
| 140 | [Removing rows never gives up or waits](#140-removing-rows-never-gives-up-or-waits) | Endless loop, and more load on a busy table | Reading the code | Fixed 2026-12-24 |
| 141 | [A table named by its ARN is refused](#141-a-table-named-by-its-arn-is-refused) | Error on every use | Reading the code | Fixed 2026-12-24 |
| 142 | [Half characters break some requests in memory](#142-half-characters-break-some-requests-in-memory) | Error or missing results, unlike DynamoDB | Reading the code, confirmed on DynamoDB Local | Fixed 2026-12-24 |
| 143 | [An item cannot be read by the key it was written with](#143-an-item-cannot-be-read-by-the-key-it-was-written-with) | Missing item, or an old value from the cache | Testing the fix for bug 142 | Fixed 2026-12-24 |
| 144 | [Keys are not sorted as the stores sort them](#144-keys-are-not-sorted-as-the-stores-sort-them) | Wrong order for anyone who sorts or compares keys | Reading the code | Fixed 2026-12-24 |
| 145 | [The integrity checker relies on reads that can be out of date](#145-the-integrity-checker-relies-on-reads-that-can-be-out-of-date) | Rows left behind, or good rows reported as errors | Writing the specification | Fixed 2026-12-24 |
| 146 | [Clearing a busy table never gives up or waits](#146-clearing-a-busy-table-never-gives-up-or-waits) | Endless loop, and more load on a busy table | Writing the specification | Fixed 2026-12-24 |
| 147 | [A cursor for the other direction is read from in the wrong direction](#147-a-cursor-for-the-other-direction-is-read-from-in-the-wrong-direction) | Wrong page | Moving the checks into Dafny | Fixed 2026-12-24 |
| 148 | [A negative number of items gives an empty page](#148-a-negative-number-of-items-gives-an-empty-page) | Mistakes are hidden | Moving the checks into Dafny | Fixed 2026-12-24 |
| 149 | [Changing an edge that is not there can damage a new one](#149-changing-an-edge-that-is-not-there-can-damage-a-new-one) | Wrong query results | Writing the specification | Fixed 2026-12-24 |
| 150 | [A node is found by a value that it does not have](#150-a-node-is-found-by-a-value-that-it-does-not-have) | Wrong query result | Writing the specification | Fixed 2026-12-24 |
| 151 | [Equal maps can be unequal](#151-equal-maps-can-be-unequal) | Values that are the same compare as different | Reading the code | Fixed 2026-12-24 |
| 152 | [Generated code depends on the computer's language](#152-generated-code-depends-on-the-computers-language) | Builds that are not the same everywhere | Reading the code | Fixed 2026-12-24 |
| 153 | [The log leaves out the versions of a refused write](#153-the-log-leaves-out-the-versions-of-a-refused-write) | Misleading log | Trying faults | Fixed 2026-12-24 |
| 154 | [Some values are stored in the computer's language, and out of order](#154-some-values-are-stored-in-the-computers-language-and-out-of-order) | Wrong order, and rows that differ between computers | Reading the code | Fixed 2026-12-25 |
| 155 | [The history of an edge has its nodes swapped](#155-the-history-of-an-edge-has-its-nodes-swapped) | Wrong stored data, which nothing in the library reads | Reading the code | Fixed 2026-12-25 |
| 156 | [Part of a connection says that there is no more](#156-part-of-a-connection-says-that-there-is-no-more) | Missing or wrong items for callers of these methods | Reading the code | Fixed 2026-12-25 |
| 157 | [An edge key sorts before null](#157-an-edge-key-sorts-before-null) | Unlike everything else in .NET | Reading the code | Fixed 2026-12-25 |
| 158 | [A cancelled mutation says that it failed](#158-a-cancelled-mutation-says-that-it-failed) | Cancelling looks like an error | Reading the code | Fixed 2026-12-25 |

Bugs 1 to 8, 11 to 14, 19 and 21 to 47 are in `GraphlessDB.Storage.DynamoDB`. All but bug 7 were
reproduced in the C#, and 14 and 31 to 46 on DynamoDB Local as well as in memory, apart from 43. Bug 44 could be
seen only once 33 was fixed. The tests
for 1 to 8 are in `LockProtocolTests`, for 11 to 13 in `DynamoDBTransactionIntegrationTests`, and
for 31 to 47 in `WholeTransactionTests`. Bug 7 was seen only in the model. Bugs 9 and 10 are in `GraphlessDB.Storage.FileBased`, and their tests are in
`FileBasedRDFTripleStoreTests`.

Bugs 20 and 48 to 64 are in the four stores. `StoreContractTests` runs the same tests on each store, and
`StoreComparison` compares them on random requests. All were reproduced before they were fixed, except
55, the unprocessed keys in 56, 61 and the empty value in 62, whose tests were written with the fix and fail if it is removed.

Bugs 140 and 141 are in `GraphlessDB.Storage.DynamoDB`, in code that only DynamoDB needs, so the in-memory store has no equivalent. Their
tests are in `BatchWriteItemTests` and `TableSchemaServiceTests`, and failed before the fix.

Bugs 142 and 143 are in the stores, and their tests in `StoreContractTests`, which runs them on each store. Bug 144 is in
`RDFTripleKeyTests` and `RDFTripleKeyWithPartitionTests`. All were reproduced before they were fixed.

Bugs 65 to 89 are in the graph. `GraphContractTests` runs the same tests on the in-memory and file stores and on
DynamoDB Local; the tests for 77 to 82 are in `GraphValuesTests`, and for 89 in the tests of each event processor. All were
reproduced before they were fixed. Bug 72 failed only on DynamoDB.

Bugs 90 to 108 are in queries. "Random queries" compares queries on random graphs with the same query on plain lists. The old
code gave a wrong answer to 353 of 1,920 (18%). `GraphContractTests` runs all of the tests on the in-memory and file stores and on
DynamoDB Local. Each of these bugs was reproduced on the old code, in memory.

Most came from how a query was run: each kind had its own code for working out what to read next, and they did not agree.
It has been replaced by one engine, `QuerySources`, which `Queries.dfy` describes.

Bugs 109 to 121 are in the core collections and the code generator. Each was reproduced before it was fixed. `RandomTreesAreAsTheProofSays`
compares 500 random trees with a list of parents. `GeneratedCodeTests` generates code from schemas, compiles it, and calls everything in it.

Bugs 122 to 127 are about what callers are told, and whether they ever succeed, which the Dafny proofs leave out. "Large" means a
write of more than 100 items, or one made while quick transactions are turned off. 122 to 126 were reproduced before they were
fixed, by `TransactionProgressTests`. The test for 127 was written with the fix, and fails without it. `BusyTransactionTests` makes 13,500
random writes to busy items, with crashes and housekeeping, and checks what each caller was told.

Bugs 128 to 132 are about what a reader sees while DynamoDB catches up, and in what order. All were reproduced before they were fixed.
128 and 129 need the scope cache, `ScopeCacheEnabled`, which is off by default. 128, 131 and 132 do not need DynamoDB, but 131 does need
an index that lags. `Bug129ScopesNeverGoBackInTime` makes 2,000 random runs of concurrent calls in a scope, and
`RandomGraphsAreReadCorrectly` compares queries with a list while the index lags.

Bugs 147 to 150 were reproduced on every store before they were fixed. For 149 and 150 the tests make another change between two
requests of the same call.

Bugs 151 and 152 are in code that does not depend on the store. Their tests are in `ConversionTests` and `GeneratedCodeTests`, and failed before the fix.

Bugs 154 to 158 are in code that every store shares, so they were the same on each. All were reproduced before they were fixed.

Bug 153 is only in the DynamoDB store, as the other stores do not log refused writes. Its test failed before the fix.

## The fix for bugs 1, 2, 3, 4 and 7

- **Guarded release**, in `VersionedItemStore.ToReleaseLockTransactWriteItem`.
  Nothing is written unless the transaction holds the lock. A backup is restored
  only if it still does. During a rollback, an item seen as unapplied is unlocked
  only if it is still unapplied. If a condition fails, `ReleaseLocksAsync` reads
  the items again and retries, up to 5 times.
- **Fenced acquire**, in `VersionedItemStore.AcquireLocksAsync`. The write that
  takes the locks also checks that the transaction is still active
  (`ITransactionStore.GetActiveCheck`). The check uses one of the items DynamoDB
  allows in a call, so a request for 100 items is locked in two calls.
- `ProcessRequestAsync` now checks the transaction before applying a write rather
  than after. The proof shows this is not needed for safety. It makes the caller
  get `TransactionRolledBackException`, not a failed condition.

`GuardedAndFencedIsCorrect` in `Protocol.dfy` proves the first two sufficient.
`Counterexamples.dfy` shows that neither is sufficient alone.

## Details

### 1. Write applied after rollback

A transaction was rolled back while its client was waiting to lock an item. The
client then locked the item, applied its write, and only afterwards checked the
transaction. It reverted using what it knew from before the write, so it removed
the lock and left the new value.

- Example: an item holding 1 was left at 11 by a rolled back transaction.
- Fixed by: fenced acquire.
- Proof: `LateApplyBreaksAtomicity`. Test: `Bug1WriteIsNotAppliedAfterRollback`.

`ShouldNotApplyAfterRollback` covers a similar case, but only for an item that did
not exist before, which worked. It also never runs: see [Test gaps](#test-gaps).

### 2. Write applied during rollback survives

A rollback read an item before the client's write was applied, and unlocked it
after. The unlock did not check that the item was still unapplied, so the new
value stayed. The client was told that its write had succeeded.

- Example: an item holding 1 was left at 11 by a rolled back transaction.
- Fixed by: guarded release.
- Proof: `ApplyDuringRollbackBreaksAtomicity`. Test:
  `Bug2WriteAppliedDuringRollbackIsUndone`.

### 3. Slow rollback overwrites another transaction

Two processes rolled back the same transaction. After the first had finished,
another transaction committed a new value. The second process then restored its
backup, with no condition on the write.

- Example: a committed value of 99 was replaced by 1.
- Fixed by: guarded release.
- Proof: `StaleRestoreBreaksIsolation`. Test:
  `Bug3SlowRollbackKeepsAnotherCommittedTransaction`.

### 4. Rollback fails after a lock conflict

When a transaction could not lock an item because another held it, rolling back
tried to release that item too. It threw `NotSupportedException` ("Rollback
without backup image not supported") if the other transaction had applied a
write. Because locks are released together, any others it held stayed locked.

- Fixed by: guarded release, which skips items the transaction does not hold.
- Test: `Bug4RollbackSucceedsWhileAnotherTransactionHoldsTheItem`.

### 5. Housekeeping always fails

`RunHouseKeepingAsync` threw `KeyNotFoundException` if there were any
transactions. `DefaultTransactionStore.ListAsync` fetched only the transaction id
(`AttributesToGet`), but then read the state, version and date as well.

- Fixed by: fetching the whole row. DynamoDB charges for a scan by the size of the
  rows read, not the attributes returned, so this does not use more capacity.
- Test: `Bug5HousekeepingCleansUpAbandonedAndFinishedTransactions`.

### 6. Crash after backup prevents commit

If a client stopped after saving an item's backup but before applying its write,
no other process could finish the commit. Each attempt saved the backup again,
which failed with `ConditionalCheckFailedException` because it existed. The
transaction could still be rolled back, so no data was lost.

- Fixed by: keeping the existing backup, in
  `DefaultItemImageStore.AddItemImagesAsync`. It cannot be out of date, because the
  fenced acquire (see above) means that the items have been locked ever since.
- Proof: `FailingOnExistingBackupPreventsCommit` shows the problem.
  `GuardedAndFencedIsCorrect` proves that keeping the backup is safe, and
  `LoneProcessCanCommit` that one process can now finish the work.
- Tests: `Bug6AnotherProcessCanCommitAfterCrashBetweenBackupAndApply` and
  `Bug6KeptBackupIsRestoredByRollback`.

### 7. Finished transaction can take a lock

A client could lock an item for a transaction that had already finished. If the
client then stopped, no process was responsible for releasing the lock. Other
transactions could not use the item until the transaction row was deleted.

- Fixed by: fenced acquire.
- Proof: `GuardsAloneAreNotEnough` shows the problem, and `NoStrandedLock` is part
  of what is proved of the fixed design.
- Test: `Bug1WriteIsNotAppliedAfterRollback` follows the same path, and checks
  that the item is left unlocked.

### 8. Finished transactions are mistaken for errors

Two places drive a transaction that belongs to someone else, and expect that it
may finish first. Both caught `TransactionCompletedException`. Nothing threw it,
and `TransactionCommittedException` and `TransactionRolledBackException` did not
derive from it, so they were not caught.

- Resolving a lock conflict: if the other transaction committed just as it was
  being rolled back for being stale, the caller's own write failed with "Transaction
  is already committed", although its transaction was still active.
- Housekeeping: after correctly finishing an interrupted commit, it reported the
  action `None` and an error. This was hidden by bug 5.
- Fixed by: deriving both exceptions from `TransactionCompletedException`, and
  adding `HouseKeepTransactionAction.Committed` to report a finished commit.
- Tests: `Bug8LockIsTakenWhenItsStaleOwnerCommitsDuringConflictResolution` and
  `Bug8HousekeepingReportsThatItFinishedACommit`.

### 9. File store pages in the wrong order

`FileBasedRDFTripleStore` sorted by the rules of the current culture, where `a`
comes before `B`. The code that merges pages compares ordinally, where `B` comes
first. When ids put the two at odds, a page could repeat an item or miss one.

- This was the cause of the occasional failure of `CanFetchNodesUsingCursorAsync`:
  11 failures in 1,078 runs before the fix, and none in 2,000 after it.
- Fixed by: ordinal sorting throughout the store.
- Test: `QueryByPartitionReturnsPredicatesInOrdinalOrder`.

### 10. File store pages backwards from the wrong end

Reading backwards from a cursor reversed the results twice, so it returned the
items furthest from the cursor instead of the nearest. With items 1 to 4, reading
two back from 4 gave 1 and 2, not 3 and 2.

- Fixed by: reversing once.
- Test: `QueryByPartitionBackwardsContinuesFromCursor`.

### 11. Condition checks ignored or refused

A write of up to 100 items is sent as one DynamoDB transaction, a quick transaction,
with conditions added so that it fails if an item is locked. For a `ConditionCheck`
they replaced the caller's condition instead of being added to it.

- `attribute_not_exists` on a key was dropped, so the write went ahead even if the
  item existed.
- Anything else was refused with `NotSupportedException`. That includes the version
  check the graph makes on a node (`CheckRDFTripleVersion`).
- Fixed by: `WithNotLocked`, which keeps the caller's condition.
- Tests: `QuickTransactionHonoursConditionCheck`, and the two
  `...GreaterThan25ItemsAsync` tests, which failed because of this.

### 12. An OR in a condition bypasses locks

The conditions that check for a lock were joined to the caller's with `AND`, without
brackets. `a OR b` became `a OR (b AND not locked)`, so whenever `a` was true the
write overwrote an item locked by another transaction. GraphlessDB itself does not
use `OR`, so this affected only direct users of `IAmazonDynamoDBWithTransactions`.

- Fixed by: `WithNotLocked`, which adds the brackets.
- Test: `QuickTransactionWithOrConditionResolvesConflict`.

### 13. Quick writes never resolve conflicts

When a quick transaction met a locked item, it was meant to finish or roll back the
transaction holding the lock, if stale, and try again. It recognised a lock from the
item DynamoDB returns with a failed condition, but did not ask for the item unless
the caller had. So an abandoned lock blocked quick writes until housekeeping ran.

- Fixed by: always asking for the item. If the lock cannot be cleared, the caller now
  gets `TransactionConflictedException` rather than `TransactionCanceledException`.
  The graph reports both as `GraphlessDBConcurrencyException`, as before.
- Test: `QuickTransactionResolvesConflict`.

### 14. Condition checks refused in large writes

A write of more than 100 items uses the locking protocol, and there a
`ConditionCheck` had to be exactly `attribute_exists` or `attribute_not_exists` on a
key. Anything else threw `NotSupportedException`, including the graph's version
check, and the transaction was rolled back. No data was harmed.

- Fixed by: the fix for bug 38, which allows any condition.
- Test: `Bug38ConditionsSeeTheItemAsItWasBeforeItWasLocked`.

### 15. In-memory writes are not all or nothing

`InMemoryRDFTripleStore` made each change in a request in turn, so when one failed its
condition the earlier ones were kept. DynamoDB makes all of them or none.

- Fixed by: rewriting the store so that a write builds new state, which replaces the
  old state only if every change succeeds.
- Test: `FailedWriteChangesNothing`.

### 16. In-memory backward queries miss an item

Backward queries stopped before the first entry in the index. A query for a prefix
that sorts after every entry threw `ArgumentOutOfRangeException`. Scans reported a next
page only when there was none. Several unit tests had been written to expect the
missing item.

- Fixed by: the same rewrite.
- Tests: the `Backward` and `Scan` tests in `InMemoryRDFTripleStoreTests`.

### 17. In-memory deletes corrupt the index

Index entries were deleted by predicate alone. If several subjects shared a predicate,
the entry for another subject could be removed, leaving one for a deleted item.

- Fixed by: the same rewrite.
- Test: `DeleteRemovesTheRightItemWhenPredicatesAreShared`.

### 18. Failed conditions raise the wrong error

Adding an item that exists, or changing one that does not, raised
`GraphlessDBOperationException` in the in-memory and file stores. The DynamoDB store
raises `GraphlessDBConcurrencyException`, which `MutateAsync` retries. So retries
could not be tested without DynamoDB. The in-memory store also ignored the condition
on `IncrementAllEdgesVersion`.

- Fixed by: raising `GraphlessDBConcurrencyException` in both.
- Tests: `MultiNodeCreateAsync` and `MultiRelatedNodeUpdateAsync`, which now run on all
  three stores.

### 19. Queries never finish if the last page is full

DynamoDB says that there may be more items whenever a page is full, even if there are
none. The DynamoDB store passed that on as `HasNextPage`. A filtered `Single` or
`SingleOrDefault` query then waited for ever for the next page, and other queries
reported a next page that did not exist.

- Fixed by: asking DynamoDB for one more item than needed, in
  `AmazonDynamoDBRDFTripleStore`. Each query may read one more item than before.
- Tests: `QueryRDFTriplesAsyncOnlyReportsANextPageIfThereIsOne`, and
  `GraphDBDynamoDBLocalTests`, which runs the graph tests on DynamoDB Local.
- The query code itself still cannot handle an empty last page. See `PLAN.md`.

### 20. File store writes are not all or nothing

`FileBasedRDFTripleStore` had the same fault as bug 15. A crash while saving could also lose the file.

- Fixed by: applying the whole write in memory, then replacing the file in one step.
- Test: `Bug20FailedWriteChangesNothing`. A crash while saving has not been tested.

### 21. Batch reads return the wrong item

DynamoDB returns the items of a batch in any order, and leaves out any that do not
exist. The committed batch read matched them to the keys requested by position, so could
return the backup of a different item. It could also not identify them if the key was not
in the projection.

- Fixed by: matching items by key, which is now always requested.
- `AmazonDynamoDBWithTransactions` refuses batch reads at a given isolation level, so this
  and bug 29 affected only code calling the read services directly.
- Test: `Bug21BatchReadReturnsTheRightItems` and `Bug21BatchReadDoesNotNeedTheKeyToBeProjected`.

### 22. Reading two items locked by one transaction fails

A committed read of several items looked up the transaction once for each, then failed
because it had the same one twice.

- Fixed by: looking up each transaction once.
- Test: `Bug22TransactReadOfTwoItemsLockedByOneTransaction`.

### 23. Reads fail if a transaction finishes meanwhile

A committed read finds the item locked, then looks up the transaction, then its backup. If
the transaction finished in between, either could have gone, and the read failed.

- Fixed by: reading the item again, up to 10 times.
- Test: `Bug23ReadSucceedsIfTheTransactionFinishesMeanwhile`.

### 24. Items locked only for reading cannot be read

If a transaction had only read an item, or had not yet written to it, a committed read
still looked for a backup. There is none for a read, so it failed.

- Fixed by: returning the item itself unless the write has been applied.
- Test: `Bug24ItemLockedOnlyForReadingCanBeRead`.

### 25. Projections ignored for locked items

When a committed read returned a backup, it returned all of its attributes.

- Fixed by: `ItemProjection`.
- Test: `Bug25ReadOfALockedItemHonoursTheProjection`, and `ItemProjectionDynamoDBLocalTests`,
  which compares it with DynamoDB Local.

### 26. Deleted items can still be read after the commit

A delete is not applied until the locks are released. Between the commit and that, a
committed read still returned the item, along with the new values of the others. If the
committing process crashed, that lasted until something else finished the transaction.

- Fixed by: the proved decision, `CommittedRead`.
- Test: `Bug26DeletedItemIsGoneOnceItsTransactionCommits`.

### 27. Transactional reads can see half a transaction

The items are read at one instant, and their transactions looked up later. If one
committed in between, its new value was returned for an item it had already written, and the
old value for one it had not.

- Fixed by: reading the items again if a transaction is found to have committed since. This costs one
  more read when an item is in the middle of being committed.
- Test: `Bug27TransactReadNeverSeesHalfATransaction`, and
  `TransactReadIsAllOrNothingWheneverTheTransactionFinishes`, which tries every point at which
  the transaction can finish.

### 28. Uncommitted transactional reads return internal attributes

`TransactGetItemsAsync` at the uncommitted level returned items as stored, with the
transaction attributes, and returned placeholders for items that do not exist.

- Fixed by: removing them, as the other reads do.
- Test: `Bug28UncommittedTransactReadHidesTransactionDetails`.

### 29. Batch reads differ from DynamoDB

Placeholders were returned as empty items, though DynamoDB leaves out items that do not
exist. `UnprocessedKeys` had the attributes that GraphlessDB adds to the request, so failed if
requested again.

- Fixed by: leaving the items out, and returning the keys as they were requested.
- Test: `Bug29PlaceholdersAreLeftOutOfBatchReads` and
  `BatchGetItemAsyncReturnsUnprocessedKeysAsRequested`.

### 30. Late backup saves another transaction's value

If a process stalled between locking an item and backing it up, and its transaction was
rolled back meanwhile, it backed up whatever the item held by then. Rollback never used that
backup, but a committed read under way could.

- Fixed by: backing up only items that the transaction still has locked, for which
  `IVersionedItemStore.GetItemsToBackupAsync` now takes the transaction id.
- Test: `Bug30LateBackupDoesNotSaveAnotherTransactionsValue`.

### 31. Commits can leave out writes

A process that applied one request recorded the transaction's latest version as applied, not
the request's. If another process had added a request meanwhile, that one was taken as
applied too. The transaction then committed without its writes.

- Fixed by: recording the request that was applied.
- Test: `Bug31AnotherProcessAppliesEveryRequestBeforeCommitting` and
  `CommitIncludesARequestAddedMeanwhile`. `RememberingTheLatestRequestLosesAWrite` in
  `TransactionExamples.dfy` shows it in the model.

### 32. Second write to an item blocks the transaction

A transaction may write an item only once, but a second write was not always refused, in the
same request or a later one. Once stored, it made every later step fail, including rollback, so
the items stayed locked.

- Fixed by: the proved decision, `RequestDecision.dfy`, made before the request is stored.
- Test: `Bug32SecondWriteToAnItemIsRefusedAndCanBeRolledBack` and
  `Bug32TwoWritesToAnItemInOneRequestAreRefusedAndCanBeRolledBack`.
- **Transactions already stuck this way are not repaired by the fix.** Housekeeping reports
  them with the error "Previously applied requests are invalid", and they need clearing by hand.

### 33. Transaction cannot continue after reading its own write

Reading an item that the transaction had written was accepted, but then counted as an invalid
second use of it, so nothing more could be done with the transaction.

- Fixed by: the same decision as bug 32. An item that is written is held for that write, whatever is read.
- Test: `Bug33TransactionCanContinueAfterReadingItsOwnWrite`.

### 34. Rollback fails for some types of value

Backups could not hold booleans, nulls or lists, or empty strings, lists and maps. Rolling back
an item with one failed, as did a committed read of it.

- Fixed by: supporting every type in `ImmutableAttributeValue`.
- Test: `Bug34RollbackRestoresEveryTypeOfValue`.

### 35. Stored requests lose some values

Requests are stored so that another process can finish them. Binary values were stored as if they
were text, and empty values could not be read back.

- Fixed by: storing binary as base64, under new names. The old form can still be read, but an
  earlier version cannot read the new one, so **do not run both versions at once with binary values**.
- Test: `Bug35AnotherProcessCanWriteEveryTypeOfValue` and `CanReadBinaryWrittenByEarlierVersions`.

### 36. Conditions on deletes are ignored

- Fixed by: checking the condition once the item is locked.
- Test: `Bug36DeleteHonoursItsCondition` and `Bug36DeleteInALargeWriteHonoursItsCondition`.

### 37. An OR in a condition bypasses the lock in transactions

Bug 12 was this fault in quick transactions. Puts and updates in full transactions had it as well.

- Fixed by: `Both` in `ExpressionDecision.dfy`, which puts each condition in brackets.
- Test: `Bug37ConditionWithOrDoesNotBypassTheLock`.

### 38. Conditions see the lock on a missing item

Locking an item that does not exist creates a row with its key, and conditions were evaluated
against it, so `attribute_exists(id)` held. Condition checks avoided that by refusing all but
two forms, which was bug 14. Some failures also raised the wrong type of exception.

- Fixed by: `HideKey` in `ExpressionDecision.dfy`, which replaces the key in the condition with an
  attribute that no item has. `PlaceholderLooksMissing` proves that nothing of the row is then seen.
- Test: `Bug38ConditionsSeeTheItemAsItWasBeforeItWasLocked`, which compares with DynamoDB's answer.

### 39. Some updates fail in transactions

Updates without a `SET` clause, or with it in lower case, failed or were refused.

- Fixed by: `AddAssignment` in `ExpressionDecision.dfy`.
- Test: `Bug39EveryKindOfUpdateIsSupported`.

### 40. The caller's requests are changed

Internal conditions, names and values were added to the objects that the caller passed in.

- Fixed by: building new requests.
- Test: `Bug40RequestsAreNotChanged`.

### 41. Another process cannot commit some requests

If a request asked for the old values, a process that found it already applied failed. If it asked
for the new values, it was given the old ones.

- Fixed by: loading the backup for the old values, and reading the item for the new ones.
- Test: `Bug41AnotherProcessCanCommitRequestsWithReturnValues` and `Bug41RetryReturnsTheSameValues`.

### 42. Some key names cannot be used

Tables whose key is a reserved word, or has a character such as `-` in it, could not be used in
transactions.

- Fixed by: using a placeholder for each key name.
- Test: `Bug42KeyCanHaveAnyName`.

### 43. Quick transactions drop their token

`ClientRequestToken`, which makes a retry safe, was not passed on.

- Fixed by: passing it on, with the other options. It still has no effect on a write too large
  for a quick transaction.
- Test: `Bug43QuickTransactionKeepsItsToken`.

### 44. Checked item that is missing can be read

Once a transaction had checked that an item does not exist, reading it returned the row that locks it.
Bug 33 hid this, by failing first.

- Fixed by: treating an item as missing if its row was created by the lock and not yet written.
- Test: `Bug44ReadOfAMissingItemAfterCheckingItIsEmpty`.

### 45. Unsupported return values are refused too late

- Fixed by: refusing them before the request is stored.
- Test: `Bug45UnsupportedReturnValuesAreRefusedBeforeAnythingIsWritten`.

### 46. Housekeeping sees only part of the table

It looked at one page of transactions. If those needed nothing, it never reached the rest. It also
reported transactions as removed when they had been kept.

- Fixed by: reading on until it has found enough that need work. `ITransactionStore.ListAsync` now
  takes a condition, **which is a breaking change** for anyone who implements it.
- Test: `Bug46HouseKeepingReachesEveryTransaction` and
  `RunHouseKeepingAsyncDoesNotReportATransactionThatWasKeptAsRemoved`.

### 47. Reads in a transaction can be out of date

`GetItemAsync` locked the item but did not ask for a consistent read, so could return the value
from before the lock, or before the transaction's own write.

- Fixed by: always reading consistently.
- Test: `Bug47ReadsInATransactionAreConsistent`, in memory only, because DynamoDB Local is always consistent.

### 48. File store increments ignore their condition

`FileBasedRDFTripleStore` checked the condition of every kind of write except `IncrementAllEdgesVersion`,
so a writer with an out of date version succeeded.

- Fixed by: the file store now uses the same code as the in-memory store.
- Test: `Bug48IncrementHonoursItsCondition`.

### 49. File store ignores DisableTransaction

Deleting an item that is already gone succeeds on DynamoDB when the request has `DisableTransaction`.
The file store refused it, so a delete could not be repeated.

- Fixed by: as 48.
- Test: `Bug49DeletesWithoutATransactionCanBeRepeated`.

### 50. File store scans never end

A scan ignored where it was asked to continue from, so every page was the first one.

- Fixed by: as 48.
- Test: `Bug50ScanContinuesFromTheCursor`.

### 51. File store restarts if the last item is deleted

A query looked for the item it was asked to continue from. If that had been deleted since, it began again.

- Fixed by: as 48. The place is found by its order, whether or not the item is there.
- Test: `Bug51PagingContinuesIfTheLastItemIsDeleted`.

### 52. File store finds items by their old partition

Updating an item with a new partition left the old one in the index.

- Fixed by: as 48. The index is made from the items when they are read. The file under `indexes` is no longer read or
  written, but an existing one is not deleted. An older version of the library would use it, out of date.
- Test: `Bug52UpdateMovesAnItemToItsNewPartition`.

### 53. File store loses what it cannot read

Lines that could not be read were skipped without any error, and the next write saved the file without them.

- Fixed by: stopping with an error that names the line, and changing nothing.
- Test: `Bug53DamagedFileIsReportedAndKept`.

### 54. DynamoDB store ignores the edges version given

`UpdateAllEdgesVersion` stored the expected version plus 1, not the version in the request, and failed if there
was no expected version. The only caller always asks for the expected version plus 1, so no data was affected.

- Fixed by: storing the version given, as the other stores do.
- Test: `Bug54EdgesVersionIsSetToTheOneGiven`, `Bug54UpdateAllEdgesVersionSendsTheVersionGiven`.

### 55. Deletes can be left undone

DynamoDB can do only part of a batch, for example if it is busy, and returns the rest as unprocessed. For writes
with `DisableTransaction`, the store ignored that and reported success.

- Fixed by: sending the rest again, and failing with `GraphlessDBThroughputExceededException` after 7 retries.
- Test: `Bug55UnprocessedDeletesAreRequestedAgain`. The response is simulated, as DynamoDB Local always does the whole batch.

### 56. Some batch reads fail

As in bug 55, but reads failed at once. They also failed if a key was repeated, which the other stores allow.

- Fixed by: requesting unprocessed keys again, and each key once.
- Test: `Bug56UnprocessedKeysAreRequestedAgain`, `Bug56KeysCanBeRepeated`.

### 57. DynamoDB store pages can be short or empty

A page was counted before removing locks on items that do not exist, and DynamoDB ends a page early at 1 MB. So
a page could have too few items, or none, and still say that there were more. Callers continue from the last item of a
page, so an empty one failed or never ended.

- Fixed by: reading on until the page is full or there is nothing left. `StoreReads` in `StoreContract.dfy` proves the page exact.
- Test: `Bug57PlaceholdersAreNotCounted`, `Bug57PageIsFullEvenIfTheItemsAreLarge`.

### 58. Failed writes keep failing with the cache

A write that failed because of an out of date item left that item in the cache, so trying again in the same scope
failed in the same way.

- Fixed by: removing the items from the cache whether or not the write succeeds. `Cache.dfy` shows that this is needed.
- Test: `Bug58FailedWriteForgetsWhatItWasBasedOn`.

### 59. Cached queries go back in time

A query made with `DisableInconsistentCacheRead` was cached apart from the same query without it. So after seeing
new results, the next query could return the old ones.

- Fixed by: replacing the cached results, however they were requested.
- Test: `Bug59QueriesDoNotGoBackInTime`.

### 60. Slow read hides a later write

A read that began before a write in the same scope, but finished after it, put the old value in the cache. The
scope then did not see its own write.

- Fixed by: not caching what was read if a write has finished since the read began. `Cache.dfy` proves it.
- Test: `Bug60SlowReadDoesNotHideALaterWrite`.

### 61. Integrity check fails during transactions

The check read locks on items that do not exist as though they were items, and failed because they have no value.

- Fixed by: leaving them out.
- Test: `Bug61LockedItemsThatDoNotExistAreLeftOut`, with a simulated scan.

### 62. Empty values cannot be stored

The DynamoDB store refused an item with an empty value, such as a text property set to `""`, and a query with an
empty prefix. DynamoDB allows the first, and the other stores allow both.

- Fixed by: sending the empty value, and leaving out an empty prefix.
- Test: `Bug62EmptyValuesCanBeStored`.

### 63. In-memory store reports a different error

If one part of a write was invalid and another had a failed condition, the in-memory store reported whichever came
first. DynamoDB Local reports the invalid one.

- Fixed by: deciding every part before applying any.
- Test: `InMemoryStoreBehavesLikeDynamoDBAsync`.

### 64. File store accepts invalid requests

It accepted any table name, and two operations on one item in a request.

- Fixed by: as 48.
- Test: `TableMustExist`, `ItemCannotBeWrittenTwiceInOneRequest`.

### 65. Clearing a graph clears others

`ClearAsync` deleted every graph in the table with a name that starts with the one given, so clearing `app` also deleted `app2`.

- Fixed by: including the `#` that ends the name.
- Test: `Bug65ClearLeavesOtherGraphsAlone`.

### 66. In-and-out queries return only in-edges

`GetInAndOutToEdgeConnectionAsync` left out the edges in the other direction. Four tests expected the wrong number, two with a note that it looked wrong.

- Fixed by: reading both directions and merging them. An edge from a node to itself is returned once.
- Test: `Bug66InAndOutEdgesIncludeBoth`.

### 67. Paging back from a cursor is wrong

A cursor held a position for each partition, which was only right in the direction it was made for. Paging back from the first result returned every result.

- Fixed by: starting every query after the last result returned. `GraphPages.dfy` proves that each result is read once, in order.
- Test: `Bug67PagesCanBeReadBackFromAnyCursor`.

### 68. Second page of all edge types fails

Reading the edges of every type threw an exception on the second page.

- Fixed by: as 67.
- Test: `Bug68EdgesOfEveryTypeCanBePaged`.

### 69. Overlapping values repeat results

Looking for values that begin with `a` or `ab` returned a node once for each value that it matched.

- Fixed by: leaving out repeats when merging.
- Test: `Bug69NodeMatchingTwoValuesIsReturnedOnce`.

### 70. Text with a # cannot be saved

A node could not be saved if a queryable property contained a `#`. Edges could.

- Fixed by: allowing it. The value is the only part of the key that can contain one, so the key can still be read back, as `KeyText.dfy` proves.
- Test: `Bug70PropertyCanHaveAHash`.

### 71. Long values are not found

Only the first 100 characters are in the key, but queries looked for the whole value there.

- Fixed by: looking for the first 100, and then comparing the whole value.
- Test: `Bug71LongValuesCanBeFound`.

### 72. Shortening splits a character

If the 100th character was half of an emoji, the key sent to DynamoDB was not the key read back, and the next update failed.

- Fixed by: not splitting it. The in-memory store now replaces half characters as DynamoDB does.
- Test: `Bug72LongValueCanEndWithinACharacter`.

### 73. Some characters are out of order

DynamoDB sorts by UTF-8 bytes, and .NET by UTF-16 units, which differ for emoji and other characters from U+10000. Merging partitions, and the in-memory and file stores, used the second.

- Fixed by: comparing as DynamoDB does, in `Utf8Text`.
- Test: `Bug73TextIsInTheOrderOfItsBytes`.

### 74. Edges of busy nodes cannot be updated

Only the first 1,000 property rows of a node were read, so an edge with rows after those could not be updated.

- Fixed by: reading them all, from whichever of the two nodes has fewer.
- Test: `Bug74EdgeOfABusyNodeCanBeUpdated`.

### 75. Deletes leave property rows

The rows to delete were worked out from the entity given, not from what was stored.

- Fixed by: deleting the rows that are stored.
- Test: `Bug75DeletedEdgeLeavesNothing`, `Bug75DeletedNodeLeavesNothing`.

### 76. Changes after 100 characters are lost

If a node's property changed only after its first 100 characters, its row kept the old value.

- Fixed by: comparing the whole row.
- Test: `Bug76UpdateKeepsTheWholeValue`.

### 77. Different writes share a token

Tokens were cut to 36 characters, so a second write with a long id, differing only at the end, was taken for a repeat of the first.

- Fixed by: using a hash of a long id.
- Test: `Bug77DifferentMutationsHaveDifferentTokens`.

### 78. Cursors lose children

`GetSubTree` kept only the last child of each node in a cursor.

- Fixed by: keeping them all.
- Test: `Bug78EveryChildOfACursorIsKept`.

### 79. Ids cannot contain a #

A global id could be made from an id with a `#`, but not read back.

- Fixed by: splitting at the first `#`.
- Test: `Bug79IdsAreReadBackAsTheyWereWritten`.

### 80. Old versions are not recognised

`HasBlob.IsHasBlob` was always false, because of a stray `$`. Its test had the same mistake.

- Fixed by: removing it.
- Test: `Bug80BlobIsRecognised`.

### 81. Shortened results say there are no more

`Truncate` left results out without setting `HasNextPage`.

- Fixed by: setting it, or `HasPreviousPage` when reading backward.
- Test: `Bug81TruncatedConnectionHasMore`.

### 82. Some numbers are out of order

Stored as text, -1.5 came after -1, and 2.5E+20 could come before 2E+20.

- Fixed by: changing how those are stored. `Numbers.dfy` proves the order. See the migration note below.
- Test: `Bug82NumbersSortInOrder`, `RandomNumbersSortInOrder`.

### 83. Edge can be added to a node being deleted

One request could delete a node and add an edge to it.

- Fixed by: refusing it.
- Test: `Bug83EdgeCannotBeCreatedToANodeBeingDeleted`.

### 84. Edge cannot be deleted twice in a second

The record of a deleted edge has the time to the second, so deleting it, adding it again and deleting it within a second failed.

- Fixed by: recording the time in full.
- Test: `Bug84EdgeCanBeDeletedTwiceInASecond`.

### 85. Concurrent edge updates damage the index

Two updates to an edge at once could both succeed, leaving property rows from each.

- Fixed by: giving each write to an edge its own stamp, which the next write must match. `StampIsNeeded` in `Graph.dfy` shows why.
- Test: `Bug85ConcurrentEdgeUpdatesLeaveOneOfThem`.

### 86. Node with edges can be deleted

Nothing checked for remaining edges.

- Fixed by: refusing it, unless the edges are deleted in the same request or the caller asks for no check.
- Test: `Bug86NodeWithEdgesCannotBeDeleted`, `Bug86EdgesInEitherDirectionPreventDeletion`.

### 87. Deleted node breaks queries

The index can be out of date. If it had a node that was since deleted, the whole query failed.

- Fixed by: leaving the node out.
- Test: `Bug87DeletedNodeIsLeftOut`.

### 88. Equals finds longer values

Looking for `ab` with `Equals` also returned `abc`.

- Fixed by: matching the whole value.
- Test: `Bug88EqualsOnlyFindsEqualValues`.

### 89. Events are lost if a handler fails

In the in-memory and file stores, an event whose handler failed was lost, with all those after it.

- Fixed by: putting them back, to be tried again in order next time.
- Test: `Bug89EventsAreNotLostWhenAHandlerFails`.

### 90. Edge filters are ignored

A filter on a property of an edge was applied only if the store could do it, which is for `Eq` and `BeginsWith` on the property that the results are ordered by. Any other filter was silently ignored.

- Fixed by: applying the filter to what the store returns. `FilteringInTheStoreChangesNothing` in `Queries.dfy` proves that doing both is right.
- Test: `Bug90EdgesAreFilteredByEveryKindOfFilter`.

### 91. Less than means greater than

`StringFilter.Lt` was reversed. Two unit tests expected it.

- Fixed by: using the proved comparison.
- Test: `Bug91LessThanMeansLessThan`.

### 92. Filters and results sort text differently

As bug 73, but in `Lt`, `Le`, `Gt` and `Ge`: characters from U+10000 were compared by UTF-16 unit.

- Fixed by: comparing as the stores do.
- Test: `Bug92TextIsComparedInTheOrderOfTheStore`.

### 93. Where can loop for ever

`Where` followed by `SingleOrDefault`, or by another `Where`, might never finish. It could also say that there is a next page, which was then empty.

- Fixed by: a new query engine, described above.
- Test: `Bug93WhereFinishes`, `Bug93WhereOnlyHasANextPageIfItHasItems`.

### 94. Where reads inconsistently

The predicate was always told not to use consistent reads, whatever the query asked for.

- Fixed by: passing the setting on.
- Test: `Bug94WhereIsToldToReadConsistently`.

### 95. Single counts the wrong items

With a filter on edges, `Single` and `SingleOrDefault` failed because of edges that the filter should have left out, or returned one of them.

- Fixed by: as 90 and 93. `ReadSingle` in `Queries.dfy` proves the count.
- Test: `Bug95SingleCountsTheItemsThatMatch`.

### 96. Paging edges of several nodes fails

Reading the edges of a list of nodes in pages could fail with "Matching cursor not found" or "The cursor is not for an edge of these nodes".

- Fixed by: as 93.
- Test: `Bug96NodesOfFilteredNodesEdgesArePaged`.

### 97. Nodes at both ends of edges are missed

The cursor for `InAndOutFromEdges` did not say which end of the edge it was for, so the next page left out the other end, repeated it, or never ended.

- Fixed by: adding the end to the cursor. Old cursors are still accepted.
- Test: `Bug97BothEndsOfAnEdgeCanBeOnDifferentPages`.

### 98. Pages cannot be read backward

`ConnectionArguments.GetLast` always failed with "First or Last must be specified".

- Fixed by: as 93.
- Test: `Bug98PagesCanBeReadBackward`.

### 99. Zip fails if a side is empty

`Zip` failed on the second page if one side had no items, and in some other cases.

- Fixed by: as 93.
- Test: `Bug99ZipCanHaveAnEmptySide`.

### 100. Empty next pages, and short pages

`HasNextPage` was true if any part of the query had more, even if none of it would be in the result. Pages could be shorter than asked for, with more to come.

- Fixed by: reading on until the page is full and it is known whether there is more. `ReadPage` in `Queries.dfy` proves this.
- Test: `Bug100ThereIsOnlyANextPageIfItHasItems`.

### 101. Missing edge is waited for

Reading an edge that does not exist was retried for ever, more and more slowly, instead of failing.

- Fixed by: throwing `EdgesNotFoundException` at once.
- Test: `Bug101MissingEdgeIsReported`.

### 102. Deleted edge stops queries

As bug 87, for edges. If the index still had an edge that was since deleted, the whole query was retried for ever.

- Fixed by: leaving the edge out.
- Test: `Bug102DeletedEdgeIsLeftOut`.

### 103. Node filter looks at 25 edges

A filter on the nodes at the other end of a node's edges looked only at the first 25 edges.

- Fixed by: looking at all of them.
- Test: `Bug103FilterLooksAtAllOfTheNodesEdges`.

### 104. Filter fails if a node was deleted

The same filter, and those on the nodes of an edge, failed if the edge was to a deleted node.

- Fixed by: ignoring such an edge.
- Test: `Bug104FilterIgnoresEdgesToDeletedNodes`.

### 105. Unsupported node filter is ignored

Filtering nodes by the properties of their edges did nothing.

- Fixed by: throwing `NotSupportedException`.
- Test: `Bug105FilterThatIsNotSupportedIsRefused`.

### 106. Unsupported order finds nothing

Ordering edges by a property that is not queryable returned no edges.

- Fixed by: throwing an exception, as for nodes.
- Test: `Bug106EdgesCannotBeOrderedByAPropertyThatIsNotQueryable`.

### 107. Page size is ignored

After `FirstOrDefault` and `SingleOrDefault`, the `PageSize` option for edges had no effect.

- Fixed by: using it.
- Test: `Bug107PageSizeIsUsedAfterFirstOrDefault`.

### 108. Generated filters name the wrong edge

Generated edge filters had the name in the schema (`UserLikesUser`), but edges are stored by the name of the class (`UserLikesUserEdge`).

- Fixed by: generating the name of the class.
- Test: `Bug108GeneratedFilterNamesTheTypeOfTheEdge`.

### 109. Different trees compare as equal

`ImmutableStructuralEqualityComparer` compared the keys of two dictionaries twice, and never the values. So two queries or cursors of the same shape were equal, whatever was in them. It also failed on keys that cannot be sorted. A unit test required this.

- Fixed by: comparing the values, and looking keys up instead of sorting them.
- Tests: `Bug109TreesWithDifferentNodesAreDifferent`, `Bug109AnythingCanBeCompared`.

### 110. Zip fails if its queries share a part

Queries made from the same variable, such as `users.Zip(users)`, or both ends of one node's edges, share parts with the same keys. In the combined query those parts had two parents, and reading it failed.

- Fixed by: giving the shared parts of the second query new keys.
- Test: `Bug110QueriesWithTheSameStartCanBeZipped`.

### 111. Trees accept edges that are not a tree

`AddEdge` let a node have two parents, or be above itself, and `AddNode` ignored a node added twice. Nothing in the library made a cycle.

- Fixed by: refusing them. `CollectionDecision.dfy` says which.
- Tests: `Bug111EdgesThatWouldNotLeaveATreeAreRefused`, `Bug111KeysOfAnAddedTreeMustBeNew`.

### 112. Equal dictionaries can be unequal

`ImmutableDictionarySequence`, which identifies items in transactions, compared entries in order. If two keys have the same hash, the order depends on which was added first. For text that is about one pair in four billion.

- Fixed by: not depending on the order.
- Test: `Bug112DictionariesAreEqualHoweverTheyWereMade`.

### 113. Empty tree with number keys has a root

`GetRootNodeOrDefault` looked for the node with key 0. The library uses only text as keys.

- Fixed by: checking whether the tree is empty.
- Test: `Bug113EmptyTreeWithNumbersAsKeysHasNoRoot`.

### 114. Edges cannot have enum properties

The filter generated for such an edge passed on the wrong type.

- Fixed by: converting it.
- Test: `Bug114EdgesCanHaveEnumProperties`.

### 115. Some namespaces do not work

A graph in a file-scoped namespace (`namespace App;`) had nothing generated. In nested namespaces only the innermost was used.

- Fixed by: asking the compiler for the namespace.
- Test: `Bug115EveryKindOfNamespaceWorks`.

### 116. Full name of the attribute is ignored

`[GraphlessDBSchemaAttribute]`, `[GraphlessDB.GraphlessDBSchema]` and extra spaces were not recognised.

- Fixed by: leaving it to the compiler, which had already found the attribute.
- Test: `Bug116TheAttributeCanHaveItsFullName`.

### 117. Same name twice stops generation

A node and an edge with the same name, or two graphs that both had a `User`, were given the same file name.

- Fixed by: using the names of the graph and of the class.
- Tests: `Bug117ANodeAndAnEdgeCanHaveTheSameName`, `Bug117TwoGraphsCanHaveNodesWithTheSameName`.

### 118. Blank lines in a schema

A blank line was an error, except in an enum, where it was a value with no name.

- Fixed by: ignoring them.
- Test: `Bug118BlankLinesAreAllowed`.

### 119. Incomplete schemas are accepted

The last entity was left out if its `}` was missing. An edge without `in` or `out`, and empty names and types, were accepted.

- Fixed by: refusing them.
- Test: `Bug119IncompleteSchemasAreRefused`.

### 120. Names used twice are not reported

A graph can have several schemas. The check for names used twice looked at each alone, and not at the names of classes.

- Fixed by: checking them together.
- Tests: `Bug120NamesUsedTwiceInDifferentSchemasAreReported`, `Bug120NamesUsedTwiceAreReported`.

### 121. Node without CreatedAt does not compile

Every node must have `CreatedAt: DateTime` in the schema. Without it, the generated code did not compile.

- Fixed by: saying so.
- Test: `Bug121NodesMustHaveCreatedAt`.

### 122. Committed writes are reported as failed

DynamoDB cancels a transactional request if another is writing to one of its items at that moment (`TransactionConflict`), and the
AWS SDK does not try again. The library did not allow for this. If it happened while a large write was releasing its locks, the write
had been committed but the caller got an exception. The graph then tried the write again. A lost response to the commit did the same.

- Fixed by: once the outcome is decided, failing to release the locks is not an error. It is tried up to 5 times, and is then left to
  whoever next needs the items, or to housekeeping. If an error turns out to have come after the commit, the call succeeds.
- Specification: `CallersAreToldTheTruth` in `Transactions.tla`. `Bug122.cfg` and `Bug122LostResponse.cfg` show the bug.
- Tests: `Bug122CommittedWriteIsNotReportedAsFailed` and three others, `CallersAreToldTheTruth`.

### 123. Finished write is reported as failed if removed

If another process finished a committed transaction, and housekeeping then removed it, the process that made it got
`TransactionNotFoundException`. Housekeeping normally waits 5 minutes, so this needed a slow process or a short wait.

- Fixed by: treating a transaction that has been removed after its outcome was decided as finished.
- Specification: `Bug123.cfg` shows the bug.
- Test: `Bug123CommittedWriteIsNotReportedAsFailedIfAnotherProcessRemovesIt`.

### 124. Large writes can block each other for ever

Large writes locked their items in the order given. Two that named the same items in different orders could each lock what the
other needed, both give up, and both try again, without end. In the test, both failed 30 times out of 30.

- Fixed by: `LockOrder`. Large writes and reads lock items in the same order, whatever order they are given in. Whoever has the last
  item that is wanted by others can then always finish.
- Specification: `EveryoneFinishes` in `Progress.tla`. `Bug124.cfg` shows the bug.
- Tests: `Bug124LargeWritesToTheSameItemsDoNotBlockEachOtherForEver`, `Bug124LargeReadsLockInTheSameOrderAsWrites`.

### 125. Reads fail if an item is being written

DynamoDB also cancels a transactional read for the reason given in bug 122, and the exception went to the caller.

- Fixed by: `BusyItems`, which tries again up to 5 times, waiting a little longer each time.
- Test: `Bug125ReadsWaitForItemsBeingWritten`.

### 126. Finishing a transaction sets its date back

Committing or rolling back wrote the date that the process had in memory, which was that of the start of the transaction.
Housekeeping could then remove the transaction as soon as it finished.

- Fixed by: writing the current date.
- Test: `Bug126FinishingATransactionUpdatesItsDate`.

### 127. Write rolled back by another process is not retried

A process that needs an item can roll back a transaction that has not been updated for 10 seconds. If that was a large write by the
graph, its caller got `TransactionRolledBackException`, which the graph does not retry.

- Fixed by: reporting it as `GraphlessDBConcurrencyException`, as for other conflicts.
- Test: `Bug127WriteRolledBackByAnotherProcessCanBeRetried`.

### 128. Queries miss writes made in the same scope

With the scope cache, a query that was not consistent kept returning its first result, even after the scope had added or removed
something. A query that began before a write, and finished after it, was remembered too. Bugs 58 to 60 were about this for items.

- Fixed by: a write makes the scope forget its queries of what was written, its scans, and its queries by partition.
- Specification: `NeverGoesBack` in `ScopeCache.tla`. `Bug128.cfg` shows the bug.
- Tests: `Bug128QueriesSeeWritesInTheSameScope`, `Bug128SlowQueryDoesNotHideALaterWrite`.

### 129. Scopes go back in time on DynamoDB

A DynamoDB read that is not consistent can return an old value. After a write, the scope cache read the item again in that way, and so
could return, and then keep, the value from before the write. Trying again after a conflict could fail for the same reason.
`Cache.dfy` missed it because it assumed that every read is up to date. A slow read could also replace a newer one.

- Fixed by: what a scope has read or written before is only read again consistently. If something else finished during a
  read, the cache keeps neither value. `Cache.dfy` no longer makes that assumption, and proves the replacement.
- Specification: `NeverGoesBack` in `ScopeCache.tla`. `Bug129.cfg` shows the bug.
- Tests: `Bug129WritesAreSeenIfReadsLag`, `Bug129SlowReadDoesNotReplaceANewerOne`, `Bug129ScopesNeverGoBackInTime`.

### 130. Consistent query by type returns old nodes

A query for all nodes of a type took them from the index, even if asked for a consistent read, which the index cannot give. It
returned old versions, and deleted nodes. The code had a note to fix this.

- Fixed by: reading the nodes from the table, if the query is consistent.
- Specification: `IsCurrent` in `IndexedReads.tla`. `Bug130.cfg` shows the bug.
- Tests: `Bug130ConsistentQueryByTypeReturnsTheLatest`, `Bug130ConsistentQueryByTypeLeavesOutDeletedNodes`.

### 131. Queries by property trust an old index

After a property changes, the index can have the row for the old value, for the new value, or for both. A query for the old
value returned the node with its new one. A query in order of the property could return the node twice.

- Fixed by: leaving a node out if it no longer has the row that led to it. If the query is not consistent, the node is
  first read again consistently. A row that is still in the table is used, because an earlier version of the library stored some
  numbers differently (bug 82).
- Specification: `IsWhatWasAskedFor` and `NotTwice` in `IndexedReads.tla`. `Bug131.cfg` and `Bug131Twice.cfg` show the bug.
- Tests: `Bug131QueryByValueOnlyReturnsNodesThatHaveIt`, `Bug131NodeIsNotReturnedTwice`, `RandomGraphsAreReadCorrectly`.

### 132. Events are handled out of order

In the in-memory and file stores, two calls to process events at once could handle the changes to a node in the wrong order, and
one could return while the other was still handling events from before it. So could a handler that asked for events to be processed.

- Fixed by: `OneAtATime`. Calls take turns. One made by a handler returns at once, and the call that it is part of handles the events.
- Specification: `Events.tla`. `Bug132.cfg` and `Bug132Returns.cfg` show the bug.
- Tests: `Bug132EventsAreHandledInOrderByCallsAtOnce`, `Bug132HandlerCanAskForEventsToBeHandled`, for each store.

### 133. Backups are left behind for ever

A client that locks an item then saves a backup of it. If another process, such as housekeeping, finished the transaction in between, the
backup was saved after the others had been deleted. Nothing looks for the backups of a finished transaction, so it was never deleted. The
client did not have to crash. This happened in 13 of 1,440 recorded runs, which interrupt clients far more than is usual. No item was wrong.

- Fixed by: saving a backup only if the transaction is active, checked in the same request, in `DefaultItemImageStore.AddItemImagesAsync`.
- Specification: `NoBackupsLeft` in `Transactions.tla`. `Bug133.cfg` shows the bug.
- Tests: `Bug133BackupIsNotSavedOnceTheTransactionIsFinished`, in memory and on DynamoDB Local, `Bug133ImagesAreOnlyAddedToAnActiveTransaction`,
  and `TraceTests` with `utils/run-traces.sh`.

### 134. Reasons are for the wrong items

When DynamoDB cancels a write it gives a reason for each item, by position. A write in a transaction is sent in another order, in several
requests, and without deletes that have no condition. The reasons were passed on as they came, so they were for the wrong items, and there
were too few of them. `AmazonDynamoDBRDFTripleStore` logs the items that caused a failure by position, so it logged the wrong ones.

- Fixed by: `CancellationReasonExtensions.InRequestOrder`, which gives one reason for each of the caller's items. If a backup cannot be saved because
  the images table is busy, the caller gets a `TransactionConflictedException`, as when an item is busy, since the reasons are not about its items.
- Tests: `Bug134FailedConditionsAreReportedAsDynamoDBDoes`, in memory and on DynamoDB Local.

### 135. Failed conditions return our own attributes

A write can ask for the item back if its condition fails. In a transaction it came with our lock on it, such as `_TxId`, and an item that
does not exist came back as if it did, with only its key. A quick write returned the item without being asked.

- Fixed by: `VersionedItemStore.GetFailedItemAsync`, and `AmazonDynamoDBWithTransactions.InternalTransactWriteItemsAsync` for quick writes.
- Tests: `Bug135FailedConditionOfOneItemReturnsItAsTheCallerKnowsIt` and `Bug134FailedConditionsAreReportedAsDynamoDBDoes`, in memory and on DynamoDB Local.

### 136. A lost lock is reported as a failed condition

A write in a transaction also checks that the item is still locked. If another process had just rolled the transaction back, the caller was
told that its own condition failed, even if it was true or there was none.

- Fixed by: always asking for the item that failed, and going by whether it is still locked (`HasLock` in `TransactionDecision.dfy`). If not, the
  caller is told that the transaction was rolled back or committed.
- Tests: `Bug136LosingTheLockIsNotReportedAsAFailedCondition`, and `Bug37ConditionWithOrDoesNotBypassTheLock` on DynamoDB Local.

### 137. Committed delete is undone

If a client finds that its transaction has finished, it unlocks the items it has just locked. It did so even if another process had committed
the transaction. An item is only deleted when it is unlocked, so if the other process had not yet got that far, the item was unlocked and
never deleted. The caller had been told that the transaction committed.

- Fixed by: only unlocking them if the transaction was rolled back. Whoever committed it, or housekeeping, finishes it.
- Tests: `Bug137DeleteIsNotLostWhenAnotherProcessCommitsMeanwhile`.

### 138. A read without its lock returns uncommitted data

A read in a transaction locks the item and then reads it. If another process rolled the transaction back in between, a third could lock the
item and write to it, and the read returned that value without looking at whose lock it was. That transaction might never commit. An update
that returns the new item had the same fault when it had been done before.

- Fixed by: reading the lock with the item, and saying that the transaction was rolled back if it is not ours.
- Tests: `Bug138ReadInATransactionThatLostItsLockIsRefused`, and `Bug138.cfg`, where TLC finds it. Two older tests with a pretend DynamoDB
  returned items without a lock, which DynamoDB would not do, so they now return it. What they check is the same.

### 139. A leftover lock is reported as a failed condition

If an item is locked by a transaction that no longer has a record, the client releases the lock and tries again. If another process released
it first, that request failed, and its exception went to the caller: a condition had failed, for a request that may not have had one.

- Fixed by: trying again whether or not the release succeeds. If the item is still locked, the caller is told that.
- Tests: `Bug139LeftoverLockReleasedByAnotherProcessIsNotAFailure`, and the recorded runs.

### 140. Removing rows never gives up or waits

`RemoveRdfTriplesAsync` and `BatchWriteItemAsync` ask DynamoDB again for what it left undone. The limit on attempts was compared with a
count that never changed, and could not be set in any case. Neither could the waits, which were zero. So while a table was busy they
sent requests without a pause, for ever.

- Fixed by: waiting 25 ms, and twice as long each time, then failing with `GraphlessDBThroughputExceededException` after 7 retries, as the store
  has since bug 55. Both now use the same decision, in `StoreDecision.dfy`. `StoreContract.dfy` proves that the waits grow and that they end.
- Tests: `Bug140BusyDynamoDBIsGivenTimeBeforeEachRetry`, `Bug140RetriesEndIfDynamoDBStaysBusy`. The responses are simulated, as in 55.
- `MaxAttempts`, `InitialBackoff`, `MaxBackoff` and `BackoffMultiplier` of `BatchWriteItemOptions` still cannot be set, and are not used.

### 141. A table named by its ARN is refused

DynamoDB accepts the ARN of a table in place of its name. The table's keys were kept under the name in the response, then looked up by what was
asked for, which failed with `KeyNotFoundException`. Asking again also failed, as the name was already there.

- Fixed by: keeping them under what was asked for.
- Test: `Bug141TableCanBeNamedByItsArn`. The response is simulated.

### 142. Half characters break some requests in memory

.NET text can have half of a character, for example if it was cut in the middle of an emoji. DynamoDB is sent UTF-8, in which that becomes U+FFFD. The
in-memory and file stores imitated this only for adds, updates, deletes and reads of an item. Changing the version of an item's edges failed with
`KeyNotFoundException`, queries found nothing, partitions were not changed, and events had the text as it was sent. An item could also be
written twice in one request, if its key was given in both forms.

- Fixed by: `WellFormedExtensions`, which every store applies to a request before anything else.
- Tests: the four that start with `Bug142`. DynamoDB Local passed those for queries, partitions and items written twice before the fix. The other
  failed there because of bug 143.

### 143. An item cannot be read by the key it was written with

Items that DynamoDB returned were matched to the keys that were asked for, which can have half a character where the item has U+FFFD. The item was
then said to be missing. The cache did the same, and also kept items under both forms of a key, so a write with one left the old value under the other.

- Fixed by: the same change as bug 142, in the DynamoDB store and the cache.
- Tests: `Bug143HalfACharacterIsReadAsItWasWritten`, and `Bug142HalfACharacterIsTheSameInEveryWrite` on DynamoDB Local.

### 144. Keys are not sorted as the stores sort them

`RDFTripleKey` and `RDFTripleKeyWithPartition` compared UTF-16, where the stores compare UTF-8. The two differ for characters from U+10000, such as
emoji, compared with those from U+E000. The stores themselves did not use this order, so no page was wrong.

- Fixed by: using the comparison that the in-memory store uses, on which `KeyText.dfy` has a proof.
- Tests: `Bug144KeysAreSortedAsTheStoresSortThem`, for each kind of key.

### 145. The integrity checker relies on reads that can be out of date

`ClearAllDataAsync` stopped when a scan found nothing, but the scan was not consistent, so it could miss rows that were only just written and
leave them. `CheckIntegrityAsync` scanned in the same way. It could miss a new node and report the edges to it as errors, and what it reports is
meant to be given to `RemoveRdfTriplesAsync`, which deletes it.

- Fixed by: reading consistently in both. They take twice as much read capacity.
- Specification: `ClearedIsEmpty` in `StoreCalls.tla`. `Bug145.cfg` shows the bug.
- Tests: `Bug145ClearingRemovesWhatWasOnlyJustWritten`, `Bug145AnEdgeToANodeThatWasOnlyJustWrittenIsNotAnError`. The lag is simulated.
- **Limit:** the check reads a page at a time, so a node and its edge that are written while it runs can still be reported. Do not write to the
  graph while checking it, or check again before removing anything.

### 146. Clearing a busy table never gives up or waits

`ClearAllDataAsync` ignored what DynamoDB left undone. It scanned again at once and found the same rows, without a pause and for ever.

- Fixed by: deleting with the same retries as bug 140, which wait and then fail with `GraphlessDBThroughputExceededException`.
- Specification: `CallsEnd` in `StoreCalls.tla`. `Bug146.cfg` shows the bug.
- Test: `Bug146ClearingGivesUpIfDynamoDBStaysBusy`. The responses are simulated.

### 147. A cursor for the other direction is read from in the wrong direction

`new ConnectionArguments(first: 2, before: cursor)` was accepted. It gave the two items after the cursor, not those before it. In the same way,
`last` with `after` gave those before it.

- Fixed by: refusing it with an `ArgumentException`, as for other arguments that do not go together. `CheckPage` in `GraphDecision.dfy` decides.
- Test: `Bug147CursorForTheOtherDirectionIsRefused`.

### 148. A negative number of items gives an empty page

`ConnectionArguments.GetFirst(-1)` was accepted, and in memory gave no items and no error.

- Fixed by: refusing it with an `ArgumentException`. Zero is still allowed.
- Test: `Bug147CursorForTheOtherDirectionIsRefused` and `EveryCombinationOfPageArgumentsIsKeptOrRefused`.

### 149. Changing an edge that is not there can damage a new one

To update or delete an edge, `PutAsync` first reads the stamps of its rows. If the edge was not there, it had no stamp to check, and wrote without
one. The write should then fail, as the edge is not there. But if another caller created the edge in between, it succeeded, and the
rows for the new edge's properties stayed as well. The edge was then found by values that it no longer had, or after it was deleted.

- Fixed by: failing with `GraphlessDBConcurrencyException` as soon as the edge is found to be missing. `EdgeCondition` in `GraphDecision.dfy` decides.
- Specification: `EdgeRowsMatch` in `GraphCalls.tla`. `Bug149.cfg` shows the bug. `Graph.dfy` had assumed that the edge is there.
- Test: `Bug149EdgeThatWasNotThereIsNotChanged`.

### 150. A node is found by a value that it does not have

A query by a property's value reads the index, then the node, and then the row itself if the node does not seem to have it. If the node had another value when it was
read, and got the old one back before the row was read, the query returned the node with the other value.

- Fixed by: reading the node again after its row. It is returned only if it is still the same version, or now has the value. This is one more
  read, and only for rows that the node does not seem to have but that are in the table.
- Specification: `NodesAreRight` in `GraphCalls.tla`. `Bug150.cfg` shows the bug.
- Test: `Bug150NodeIsNotFoundByAValueThatItDoesNotHave`.

### 151. Equal maps can be unequal

`ImmutableAttributeValue` sorts the names in a map, so that two maps with the same content are equal. It sorted them as the computer's language does,
which can treat different names as the same, such as those that differ by a soft hyphen. Those stayed in the order they came in, so equal maps
could be unequal. No case was found where this changes what the library returns.

- Fixed by: sorting by the characters. Stored backups have the new order, but are read in any order.
- Test: `Bug151EqualMapsAreEqualInAnyOrder`.

### 152. Generated code depends on the computer's language

The generator lists the types of a graph sorted by name, as the computer's language sorts them. The same schema could then give different code on two
computers, for example if one is set to Danish, which sorts "Aa" last. The code did the same.

- Fixed by: sorting by the characters.
- Test: `Bug152TheCodeIsTheSameInEveryLanguage`.

### 153. The log leaves out the versions of a refused write

When DynamoDB refuses a write, the store logs the write's key, condition, names and values. It took the text of each value, but versions are
numbers, so the log said `:NodeVersion:` with nothing after it. The version that was expected is what somebody reading the log needs.

- Fixed by: logging the number of a value that is not text.
- Test: `Bug153EveryWriteThatWasRefusedIsLoggedWithItsVersion`.

### 154. Some values are stored in the computer's language, and out of order

The rows for a property hold its value as text, and queries sort by that text. `DateTime`, `short`, `int`, `long`, `float`, `double` and `decimal` have text
that sorts, but any other type was written with `ToString()`. So 10 came before 9 for a `byte` or `uint`, and `DateTimeOffset`, `DateOnly` and `TimeOnly` were
written as the computer's language writes them. Two computers could store the same value differently.

- Fixed by: writing every kind of number, and `DateTimeOffset` and `TimeSpan` as ticks, as the other numbers are. `DateOnly` and `TimeOnly` are written
  as in ISO 8601, and anything else that depends on a language is written in the invariant one. Text, enums, `bool`, `char` and `Guid` are as before.
- Test: `Bug154EveryValueSortsInOrderInEveryLanguage`.

### 155. The history of an edge has its nodes swapped

Deleting an edge adds a `hadIn` and a `hadOut` row to say that it was there. The key of `hadOut` had the ids of the two nodes the other way round from `hadIn`,
`in` and `out`, so `HadOutEdge.Parse` gave the wrong node for each.

- Fixed by: writing them the same way round as the others.
- Test: `EveryRowOfAnEntityIsMadeAndReadBack`, which expected the old order.

### 156. Part of a connection says that there is no more

`FromCursorInclusive`, `FromCursorExclusive`, `ToCursorInclusive` and `ToCursorExclusive` take part of a page, for callers of the library. They always said that
there was no page before or after, even if they had just left items out or the page they were given had said so. `GetPagedConnection` included the item that it
should start after. It also compared cursors as though they were in order. The library's are encoded, so with those it could return any of the items.

- Fixed by: keeping what the page said and adding what was left out, as `Truncate` does, and by finding the cursor by its place. `GetPagedConnection` now throws
  if the cursor is not there, as the others do.
- Test: `EveryPartOfAConnectionIsTaken`.

### 157. An edge key sorts before null

`EdgeKey.CompareTo(null)` was -1, but in .NET everything sorts after null.

- Fixed by: returning 1.
- Test: `EveryPartOfAnEdgeKeyIsComparedInTurn`.

### 158. A cancelled mutation says that it failed

`MutateAsync` threw `GraphlessDBOperationException` if it was already cancelled, so code that handles cancelling as .NET does took it for a failure.

- Fixed by: throwing `OperationCanceledException`, with the token. If it is cancelled after an error, it still throws that error.
- Test: `MutateAsyncThrowsOperationCanceledExceptionWhenCancelledWithoutException`.

## Stored data affected by these fixes

- **Other values (154):** properties of the types that the fix lists are stored differently. Those already stored are still found, but can be out of order until their
  node or edge is next updated, which rewrites its rows.
- **Deleted edges (155):** `hadOut` rows already stored keep the old order, and nothing rewrites them. In those the first id is the one that the row is stored
  under, its `Subject`. In new ones it is the second.
- **Backups left behind (133):** those already in the images table remain. A row can be deleted if its transaction, which is the part of its
  id before the last `_`, is not in the transactions table.
- **Numbers (82):** negative `float`, `double` and `decimal` values are stored differently, and so are `float` and
  `double` values below 0.0001 or from 1E+15. Until rewritten, those already stored can be out of order or not found.
  Updating a node or edge rewrites its rows. No other number changes: 20,000 random values of each kind were compared with the old code.
- **Edges (149):** rows left behind by this bug stay until the edge is next updated or deleted.
- **Edges (85):** an edge written by an earlier version has no stamp, so its first update is not protected.
- **Rows left behind (75):** updating or deleting the node or edge removes them. Those of nodes already deleted remain.

## Known limits of the graph

- Text is sorted together with the `#` after it, so "John Smith" comes before "John". A space, `!` and `"` are lower than
  `#`. Fixing it would mean rewriting every stored property.
- The decimals `1.0` and `1` are stored differently, so one is not found by looking for the other.
- If a property changes while pages ordered by it are being read, the node can appear at both places, or neither.
- `ConnectionExtensions.GetPagedConnection` compares cursors as text, which is not their order. Nothing in the library uses it.
- An event whose handler always fails holds up those after it.

## Changes in behaviour from bugs 90 to 108

- These now throw an exception instead of giving wrong results: ordering edges by a property that is not queryable, filtering
  nodes by properties of their edges, reading a zip backward, and reading an inner part of a query backward.
- A missing edge is reported at once. Queries are no longer retried as a whole, which was only done for missing edges.
- The result context has only the final result, not those of the inner parts of the query.
- The cursors of `Zip` and `InAndOutFromEdges` have changed. Those of other queries have not.

## Changes in behaviour from bugs 109 to 121

- `AddNode`, `AddEdge` and `AddSubTree` on a tree throw an `ArgumentException` if the result would not be a tree.
- Schemas that are incomplete, use a name twice, or have a node without `CreatedAt: DateTime` are refused. Generated files have new names.

## Changes in behaviour from bugs 122 to 127

- `CommitTransactionAsync`, and large writes and reads, can succeed while items are still locked. Committed reads are right
  meanwhile. The next write to the items releases them once the transaction is 10 seconds old, and so does housekeeping, so it must be run.
- Large writes and reads lock items in order of their keys, not in the order given.
- Housekeeping still reports transactions that it cannot finish.

## Changes in behaviour from bugs 128 to 132

- Some queries read more from DynamoDB, which costs more. Consistent queries by type read each node. With the scope cache, reading again
  what the scope has read or written is consistent, which costs twice as much as a read that is not.
- A query can return fewer nodes than there were rows in the index. If the last of them are left out, the query can say that there is a next
  page which turns out to be empty.
- A handler that asks for events to be processed no longer waits for them. It must not wait for some other call that processes events,
  because that call is waiting for the handler.

## Changes in behaviour from bug 133

- Saving a backup is a `TransactWriteItems` request instead of a `PutItem`, so it costs twice as much, plus the check of the transaction. There is
  one for each request in a transaction. Quick writes save none.
- The constructor of `DefaultItemImageStore` also takes an `ITransactionStore`. Nothing changes for those who use `AddDynamoDBTransactionsWithDefaultStorage`.

## Changes in behaviour from bugs 147 and 148

- `ConnectionArguments` refuses `first` with `before`, `last` with `after`, and negative numbers.

## Known limits while DynamoDB catches up

- A node that was just added, or whose property just changed, can be missing from queries by type or property until the index catches
  up, even in the scope that wrote it, and even if the query is consistent. `ClearAsync` can miss it too. Reading by id, and the edges of a node, do not use the index.
- A query by type that is not consistent can return an old version of a node, or one that has been deleted.
- A query for edges reads their keys, and then the edges. If an edge changes in between, it may not match any more.
- The library has no code for DynamoDB Streams, so handling its events is not covered. The in-memory and file stores make no event when a node is deleted.

## Known limits of transactions

- A client that makes requests one at a time with a transaction id chooses the order in which items are locked. Two that choose
  different orders can keep blocking each other.
- A quick write that DynamoDB cancels because its items are busy is not tried again by the transaction library. The graph does so.
- If the response to a commit is lost, and the transaction is finished and removed before the caller asks again, the caller is told
  that the transaction was not found.

## Known limits of queries

- Queries for the nodes of edges, and zips, give each node once on a page. It can come again on a later page, because the
  cursor does not say which nodes have been returned. No node is missed.
- With reads that are not consistent, an edge that was only just added can be left out.
- Text filters on a property that has no value never match, not even `Ne`.
- `IntFilter` is not supported, and says so.

## Known limits of the code generator

- If a schema is refused, the compiler shows the reason as a warning (CS8785), and then errors about the missing code.
- A graph must be in a namespace.

## Test gaps

`GetItemCommittedConcurrentCommit` was meant to check a read during a commit. It did not,
because the response it set up for the transaction was never used, and it hid the wrong
backup. Both are now fixed.

`RDFTripleStoreDynamoDBLocalTests` makes the same random requests to the in-memory store
and to the DynamoDB store, and compares the responses. It leaves out scans, because the tests share a table.
The file and cached stores are compared with the in-memory store, including scans.

`DynamoDBTransactionIntegrationTests` had never run. Its tests now run against
DynamoDB Local through `DynamoDBLocalTests`, using `utils/run-integration-tests.sh`,
and in CI. Without DynamoDB Local they are reported as skipped. They also run
against `InMemoryDynamoDB`, a test double, through `InMemoryIntegrationTests`, which
needs no container. Putting bugs 11 to 13 back makes the same tests fail on both. On the first run 9 of
60 failed: 2 because of bug 11, and 7 because the tests were out of date. One of the 7
expected bug 7.

Nothing has been tested against DynamoDB in AWS. This matters most for bugs 122 and 125, because DynamoDB Local has not been seen
to cancel a request for being busy. The tests imitate it from the AWS documentation.

`RandomTransactionTests` runs the library in 700 random interleavings with crashes, and checks that
items hold exactly what was committed. It fails if bug 31 is put back. It makes only one kind of write,
so most of the others need their own tests.

Some unit tests of `Combine` and `IsSupportedConditionExpression` test copies of
those methods kept in the test files, so they show nothing about the library. The library no
longer has the second.

Fixing bugs 31 to 47 meant removing 17 unit tests that required the old behaviour, such as returning
a backup as the new values. `WholeTransactionTests` covers the same cases against both databases.

Fixing bugs 65 to 89 meant changing 13 unit tests that required the old behaviour, and removing those of
`RDFTripleExclusiveStartKeyService`, which no longer exists. `GraphContractTests` covers paging instead.

Fixing bugs 90 to 108 meant removing the 149 unit tests of the old query executors, which no longer exist. They tested each step
with mocks. `GraphContractTests` covers what they were for on real stores: 7,200 random queries in memory, and 960 on each of the
file store and DynamoDB Local. Five other tests that required the old behaviour were changed.

Fixing bugs 109 and 111 meant changing two unit tests that required the old behaviour.

Fixing bugs 155 to 158 meant changing seven tests that required the old behaviour.

Fixing bugs 136 and 137 meant changing two tests that required the old behaviour. One expected a true condition to be reported as failed, and
the other expected the locks of a committed transaction to be rolled back.

The mock request service in `AmazonDynamoDBWithTransactionsTests` said that every request had no items, so two tests stopped testing
anything with the fix for bug 124. It now returns one for each item.

DynamoDB Local does not lag, so bugs 129 to 131 cannot be shown on it. `InMemoryRDFTripleStoreOptions.WritesBehind` makes the in-memory
store lag instead. It is off unless a test asks for it, and only holds back whole writes, so `OldRowsStore` imitates an index that has part of one.
