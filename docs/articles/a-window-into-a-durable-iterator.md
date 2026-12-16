# A window into a durable iterator: what an operator needs to see, and why the first console is read-only.

A durable iterator has a committed cursor, a fetched cursor, a buffer, and a set of leases. Those four numbers tell you whether the group is working. Everything else on the page is a reason the numbers stopped moving.

The committed cursor is the prefix that will not be delivered again after a crash. The fetched cursor is how far this process has read. The gap is checkpoint lag: records sitting in the buffer or in flight. A rate beside that gap says whether the gap is draining. The rate is a ring of samples in this process. It is not in the store. After a restart it is zero until two samples exist, which is the honest answer.

Quarantine is the other number that matters. A row there is an identity the group has given up on until an operator sends it again. The console shows the identity, the reason code, and the attempt history. It does not show the payload. The payload is the consumer's business, and a page that rendered it would be a place secrets leak.

Reconcile history is the third. One epoch is not a trend. The store keeps the latest fifty summaries: when the epoch started, when it finished, how many records the scan returned, how many were new, how many the ledger expected and the source did not return. Times are absent on an epoch that was migrated from an older store. That absence is data. Inventing a timestamp would be worse.

The first console does not pause a group or redrive a row. Those actions already exist as CLI commands, and the page prints the command instead of posting it. A button would need a second token, a confirmation, and a record of who clicked it. Shipping the button without those would make the browser a control plane with a token sitting in a form. The token that is there stays in memory, is sent only as a bearer header, and is dropped when the tab closes.

A later release can wrap this HTML in a desktop shell. The HTML stays the console. The actions stay behind a token that is allowed to act, and behind an audit row the operator can read back. Until then the window is a window: you can see the iterator, and you change it from the shell you already trust.
