# Notes

Team: Arystan Toleu

**How to run my image:**
docker build -t lab2-node .
docker compose up

**One design decision and why:**
Each node has one queue and one background thread for every other node, and the thread sends
messages one by one. The next message goes out only after the previous one is confirmed, so
messages always arrive in the order they were sent. The snapshot in Part 6 needs this order.
If a confirmation is lost, the sender sends the same message again with the same number, and the
receiver skips it because it already has that number. The downside is speed, because only one
message at a time goes to each node.

**One bug I had, how I found it, and a link to the commit that fixed it:**
I did not have a bug in node.py that needed its own commit. The real problem I had was with
publishing. In the [first run](https://github.com/arsiqxx/cdc-lab2/actions/runs/52751540827) the
job "test" passed, but "publish" failed. The package was created, but it had no tag with my commit
SHA, so the image could not be pulled by that tag. I ran the jobs again without changing the code,
and the tag appeared. I did not find the exact reason, but GitHub reported problems with Actions
at that time.