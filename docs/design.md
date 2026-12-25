# Design decisions

## Hold statements in a proxy, not in the app

A library inside the app would be simpler, but it would need a version for every language and driver. All of them speak the same wire protocol, so the proxy covers them at once. The cost is that the proxy has to understand enough of that protocol to know which SQL is about to run. With prepared statements, that means remembering every `Parse` and `Bind`.

## One request moves at a time

The proxy sees connections, not requests, and an app with a pool can use any connection for any request. Other tools ask you to tag queries with a request ID.

doublebook avoids this by letting only one request move at a time. If a statement arrives on a connection nobody is using, it has to come from the request that is moving.

To know when a request has stopped moving, doublebook looks for one of four things:

- its next statement has arrived and is being held
- it has answered, and its transaction has ended
- PostgreSQL says it is waiting for a lock (`pg_blocking_pids`)
- it has been silent for 0.4 seconds, so it is waiting for something outside the database, such as a lock inside the app

Only the last one depends on time.

## Judge against one-at-a-time results, not rules

Asking users for a rule means they have to suspect the bug already. Instead, doublebook runs every subset of the requests one after the other, in every order. A request that reports success must have counted. A request that reports an error may have done nothing, so results without it are allowed as well.

### The mistake

The first version compared only the data. Its own tests showed why that isn't enough. Two requests each withdraw 80 from a balance of 100. Both read 100, both write 20, and both report success. The final balance of 20 is exactly what you get when one succeeds and the other is refused, so the data looks correct while 160 has been paid out.

The answers are now part of the result: a request may only report success if it also would have in that one-at-a-time order.

## Values that always differ

New IDs, timestamps and random UUIDs differ between any two runs. doublebook runs every one-at-a-time order twice and ignores the columns that changed. (It used to repeat only one order, and raised a false alarm in an app where that order never saved the random value.) Columns filled from a sequence are always masked, because a rolled back insert uses up a number. Foreign keys that point to a masked ID are masked with it, unless they point to a row that existed before.

## Trying fewer orders

Two requests with 8 statements each can be ordered in 12,870 ways. Two ideas make this manageable.

**Few interruptions first.** An interruption is a switch away from a request that could have continued. Most races need only one or two, which is the finding behind Microsoft's CHESS. This also means the first race found is close to the simplest one.

**Skip equal orders.** If two neighbouring statements touch different data, swapping them changes nothing. So an order is described by which pairs of dependent statements come first, and an order with a known description is skipped. This is called a Mazurkiewicz trace.

What counts as dependent follows PostgreSQL's rules. A write that isn't committed is invisible to readers, so it only depends on other writes and locks. Its `COMMIT` is what readers depend on. Above `READ COMMITTED`, the first statement takes a snapshot, so it depends on every commit.

If a statement can't be analysed (a view, a trigger, a function, unknown syntax), it counts as touching everything. That costs extra runs and never hides a race. `test_skipping_orders_never_hides_a_result` checks this by running five scenarios with and without skipping, and comparing every result.

## Resetting the data

Creating a database from a template would be clean, but the app's open connections would break on every run. Copying the tables into another schema and back keeps them open. Foreign keys and triggers are switched off while the data is put back, and that is why a superuser is needed.
