# Notes

Team: Orynbek Kairzhan, Zharylgassyn Kazhymukan (IT-2404)

**How to run my image:** take the full SHA of the last commit on `main` and start three nodes from the repository folder:

```bash
git checkout main && git pull
export IMAGE=ghcr.io/kair97/cdc-lab2:$(git rev-parse HEAD)
docker compose pull && docker compose up -d
curl -X POST localhost:8001/say -d '{"text": "hi"}'
curl localhost:8003/log
docker compose down
```

node-a, node-b and node-c listen on ports 8001, 8002 and 8003.

**One design decision and why:** every node has one queue and one background thread per peer. All messages (chat, writes,
money, snapshot markers) go through this queue one at a time, and the next one is sent only after the peer has confirmed the
previous one. So the order between two nodes is always kept. The snapshot needs this: a marker must not overtake money that was
sent before it, otherwise that money would be counted neither in a balance nor in flight. It also means that a peer that is cut off
does not slow down the client or the other peer. If a confirmation is lost, the message is sent again, and the receiver ignores it
because its number is not new. The price is speed: one message per round trip.

**One bug I had, how I found it, and a link to the commit that fixed it:** the tests passed, but they never restart a node. We
restarted node-b by hand, wrote five new keys on it, and node-a got only the last two. After a restart node-b numbers its messages
from 1 again. node-a had already taken messages 1 to 3 before the restart, so it took the first three new ones for repeats and
ignored them, but still confirmed them, so there was no error anywhere. Now every start of a node has a random run id, and messages
are counted separately for each run: [commit 969d613](https://github.com/Kair97/cdc-lab2/commit/969d613b8733de1f05ba5f406512bef35ea8a0b2). A restarted node still loses
its own old data, because everything is kept in memory.
