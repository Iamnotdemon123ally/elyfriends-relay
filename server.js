const WebSocket = require('ws');
const crypto = require('crypto');
const wss = new WebSocket.Server({ port: process.env.PORT || 8080 });

const players = new Map();
const tunnels = new Map();

wss.on('connection', (ws) => {
    let myKey = null;

    ws.on('message', (data, isBinary) => {
        if (isBinary) {
            if (data.length <= 16) return;
            const sessionId = data.subarray(0, 16).toString('hex');
            const tunnel = tunnels.get(sessionId);
            if (!tunnel) return;
            const target = (ws === tunnel.hostWs) ? tunnel.guestWs : tunnel.hostWs;
            if (target && target.readyState === WebSocket.OPEN) {
                target.send(data, { binary: true });
            }
            return;
        }

        let msg;
        try { msg = JSON.parse(data.toString()); } catch { return; }

        if (msg.type === 'AUTH' && msg.username) {
            myKey = msg.username.toLowerCase();
            const friendKeys = (msg.friends || []).map(f => f.toLowerCase());
            players.set(myKey, {
                ws,
                uuid: msg.uuid,
                username: msg.username,
                hosting: false,
                friends: new Set(friendKeys)
            });
            sendFriendStatuses(myKey);
            broadcastStatus(myKey);
        }

        if (msg.type === 'UPDATE_FRIENDS' && myKey && players.has(myKey)) {
            const oldFriends = players.get(myKey).friends;
            const newFriends = new Set((msg.friends || []).map(f => f.toLowerCase()));
            players.get(myKey).friends = newFriends;
            sendFriendStatuses(myKey);

            for (const fKey of newFriends) {
                if (!oldFriends.has(fKey) && players.has(fKey)) {
                    const target = players.get(fKey);
                    if (!target.friends.has(myKey) && target.ws.readyState === WebSocket.OPEN) {
                        target.ws.send(JSON.stringify({
                            type: 'FRIEND_ADDED_YOU',
                            fromUsername: players.get(myKey).username,
                            fromUuid: players.get(myKey).uuid
                        }));
                    }
                }
            }
        }

        if (msg.type === 'HOST_STATE' && myKey && players.has(myKey)) {
            players.get(myKey).hosting = !!msg.hosting;
            broadcastStatus(myKey);
        }

        if (msg.type === 'INVITE' && myKey && msg.targetUsername) {
            const target = players.get(msg.targetUsername.toLowerCase());
            if (target && target.ws.readyState === WebSocket.OPEN) {
                target.ws.send(JSON.stringify({
                    type: 'INVITE_RECEIVED',
                    fromUsername: players.get(myKey).username
                }));
            }
        }

        if (msg.type === 'REQUEST_JOIN' && myKey && msg.hostUsername) {
            const host = players.get(msg.hostUsername.toLowerCase());
            if (host && host.hosting && host.ws.readyState === WebSocket.OPEN) {
                const sessionId = crypto.randomBytes(16).toString('hex');
                tunnels.set(sessionId, { hostWs: host.ws, guestWs: ws });
                host.ws.send(JSON.stringify({ type: 'OPEN_LOCAL_TUNNEL', sessionId }));
                ws.send(JSON.stringify({ type: 'JOIN_READY', sessionId, hostName: host.username }));
            }
        }
    });

    ws.on('close', () => {
        if (myKey) {
            players.delete(myKey);
            broadcastStatus(myKey);
        }
        for (const [id, t] of tunnels.entries()) {
            if (t.hostWs === ws || t.guestWs === ws) tunnels.delete(id);
        }
    });
});

function broadcastStatus(changedKey) {
    for (const [key, p] of players.entries()) {
        if (p.friends.has(changedKey)) sendFriendStatuses(key);
    }
}

function sendFriendStatuses(key) {
    const me = players.get(key);
    if (!me || me.ws.readyState !== WebSocket.OPEN) return;
    const statuses = [];
    for (const fKey of me.friends) {
        const friend = players.get(fKey);
        statuses.push({
            username: fKey,
            online: !!friend,
            hosting: friend ? friend.hosting : false
        });
    }
    me.ws.send(JSON.stringify({ type: 'FRIEND_STATUSES', list: statuses }));
}

console.log('Ely.by Friends Relay running');
