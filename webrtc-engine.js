/* Room mesh: speakers exchange audio/video; audience receives audio only. */
class HadchiWebRTCEngine {
    constructor(options = {}) {
        Object.assign(this, {
            transport: null,
            signalingUrl: 'signaling.php',
            roomName: 'hadchiliwaqe-live-stream-room',
            peerId: 'peer-' + Math.random().toString(36).slice(2),
            role: 'listener',
            displayName: '',
            videoAllowed: true,
            onRemoteTrack: () => {},
            onPeerConnected: () => {},
            onPeerDisconnected: () => {},
            onMediaState: () => {},
            onState: () => {},
            rtcConfig: { iceServers: [{ urls: 'stun:stun.l.google.com:19302' }] }
        }, options);
        this.peers = new Map();
        this.members = new Map();
        this.localStream = null;
        this.running = false;
        this.polling = false;
        this.lastMessageId = 0;
        this.pollTimer = null;
        this.heartbeatTimer = null;
        this.microphoneMuted = false;
        this._unsubscribe = null;
        this._msgCounter = 0;
    }

    get speaker() { return this.role !== 'listener'; }
    get cameraOn() { return !!this.localStream?.getVideoTracks().some(t => t.readyState === 'live' && t.enabled); }
    metadata() { return { role: this.role, videoAllowed: this.speaker && this.videoAllowed, name: this.displayName, camera: this.cameraOn, micMuted: this.microphoneMuted }; }

    async start(constraints = { audio: true, video: false }) {
        if (this.running) return;
        this.running = true;
        try {
            if (this.speaker && (constraints.audio || constraints.video)) {
                if (!navigator.mediaDevices?.getUserMedia) throw Error('يلزم HTTPS أو localhost لتشغيل الميكروفون.');
                const stream = await navigator.mediaDevices.getUserMedia(constraints);
                if (!this.running) { stream.getTracks().forEach(t => t.stop()); return; }
                this.localStream = stream;
            }

            if (this.transport?.onSignal && this.transport?.sendSignal) {
                this._unsubscribe = this.transport.onSignal(async (msg) => {
                    if (!this.running || !msg) return;
                    if (msg.sender_id && msg.sender_id === this.peerId) return;
                    if (msg.room && msg.room !== this.roomName) return;
                    if (msg.target_id && msg.target_id !== this.peerId) return;
                    try { await this.handleSignalMessage(msg); } catch (e) { console.warn('Room signal', msg.type, e); }
                });
            } else {
                const res = await fetch(`${this.signalingUrl}?room=${encodeURIComponent(this.roomName)}&latest=1`, { cache: 'no-store' });
                if (!res.ok) throw Error('تعذر الوصول إلى خادم الاتصال');
                this.lastMessageId = Number((await res.json()).latest_id) || 0;
                this.pollTimer = setInterval(() => this.pollSignals(), 350);
            }

            if (!this.running) return;
            try { await this.sendSignal(null, 'join', {}); } catch (_) {}
            if (!this.running) return;
            this.heartbeatTimer = setInterval(() => this.heartbeat(), 5000);
            this.onState('connected');
            if (!this.transport?.onSignal) await this.pollSignals();
        } catch (e) { await this.stop(); throw e; }
    }

    async stop() {
        const wasRunning = this.running;
        this.running = false;
        clearInterval(this.pollTimer);
        clearInterval(this.heartbeatTimer);
        if (this._unsubscribe) {
            try { this._unsubscribe(); } catch (_) {}
            this._unsubscribe = null;
        }
        for (const id of [...this.peers.keys()]) this.closePeer(id);
        this.members.clear();
        this.localStream?.getTracks().forEach(t => t.stop());
        this.localStream = null;
        if (wasRunning) { try { await this.sendSignal(null, 'bye', {}); } catch (_) {} }
    }

    async sendSignal(target, type, payload) {
        const message = {
            id: ++this._msgCounter,
            room: this.roomName,
            sender_id: this.peerId,
            target_id: target,
            type,
            payload: { ...payload, meta: this.metadata() }
        };
        if (this.transport?.sendSignal) {
            await this.transport.sendSignal(message);
            return { ok: true };
        }
        const response = await fetch(this.signalingUrl, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(message)
        });
        if (!response.ok) throw Error(`Signaling HTTP ${response.status}`);
        return response.json();
    }

    async heartbeat() {
        if (!this.running) return;
        for (const [id, member] of this.members) {
            if (Date.now() - member.seen > 25000) {
                this.members.delete(id);
                this.closePeer(id);
            }
        }
        try { await this.sendSignal(null, 'presence', {}); } catch (_) {}
    }

    async pollSignals() {
        if (!this.running || this.polling || this.transport?.onSignal) return;
        this.polling = true;
        try {
            const url = `${this.signalingUrl}?room=${encodeURIComponent(this.roomName)}&peer_id=${encodeURIComponent(this.peerId)}&after_id=${this.lastMessageId}`;
            const res = await fetch(url, { cache: 'no-store' });
            if (!res.ok) throw Error(`Signaling HTTP ${res.status}`);
            const data = await res.json();
            if (!this.running) return;
            for (const msg of data.messages || []) {
                if (!this.running) break;
                try { await this.handleSignalMessage(msg); } catch (e) { console.warn('Room signal', msg.type, e); }
            }
            this.lastMessageId = Math.max(this.lastMessageId, Number(data.last_id) || 0);
        } catch (_) { if (this.running) this.onState('reconnecting'); }
        finally { this.polling = false; }
    }

    compatible(role) { return ['broadcaster', 'caller', 'listener'].includes(role) && (this.speaker || role !== 'listener'); }
    offersTo(id, role) {
        const priority = { broadcaster: 0, caller: 1, listener: 2 };
        return priority[this.role] < priority[role] || (this.role === role && this.peerId < id);
    }
    remember(id, meta) {
        if (!meta || !this.compatible(meta.role)) return null;
        const previous = this.members.get(id);
        const member = { ...meta, seen: Date.now() };
        this.members.set(id, member);
        if (!previous || previous.camera !== member.camera || previous.micMuted !== member.micMuted) {
            this.onMediaState(id, member);
        }
        return member;
    }

    createPeerConnection(id, role, offerer = false) {
        if (this.peers.has(id)) return this.peers.get(id);
        const pc = new RTCPeerConnection(this.rtcConfig);
        const entry = {
            pc,
            role,
            offerer,
            stream: new MediaStream(),
            pending: [],
            created: Date.now(),
            disconnectedAt: 0,
            slots: {},
            remoteSession: null,
            session: Math.random().toString(36).slice(2),
            queue: Promise.resolve()
        };
        this.peers.set(id, entry);

        if (offerer) {
            const audio = this.localStream?.getAudioTracks()[0] || null;
            entry.slots.audio = pc.addTransceiver(audio || 'audio', {
                direction: role === 'listener' ? 'sendonly' : 'sendrecv',
                streams: audio && this.localStream ? [this.localStream] : []
            });
            if (role !== 'listener' && this.speaker && this.videoAllowed && this.members.get(id)?.videoAllowed !== false) {
                const video = this.localStream?.getVideoTracks()[0] || null;
                entry.slots.video = pc.addTransceiver(video || 'video', {
                    direction: 'sendrecv',
                    streams: video && this.localStream ? [this.localStream] : []
                });
            }
        }

        pc.onicecandidate = e => {
            if (e.candidate && this.running && this.peers.get(id) === entry) {
                this.sendSignal(id, 'ice-candidate', {
                    candidate: e.candidate.toJSON(),
                    session: entry.session
                }).catch(() => {});
            }
        };

        pc.oniceconnectionstatechange = () => {
            if (this.peers.get(id) !== entry) return;
            if (pc.iceConnectionState === 'connected' || pc.iceConnectionState === 'completed') {
                entry.disconnectedAt = 0;
                this.onState('connected');
            } else if (pc.iceConnectionState === 'failed') {
                this.onState('reconnecting');
            }
        };

        pc.ontrack = e => {
            if (this.peers.get(id) !== entry || role === 'listener' || ((!this.speaker || !this.videoAllowed) && e.track.kind !== 'audio')) return;
            const track = e.track;
            if (e.streams && e.streams[0]) {
                e.streams[0].getTracks().forEach(t => {
                    if (!entry.stream.getTracks().includes(t)) entry.stream.addTrack(t);
                });
            }
            if (!entry.stream.getTracks().includes(track)) entry.stream.addTrack(track);

            const notify = () => {
                if (this.peers.get(id) === entry) {
                    this.onRemoteTrack(id, entry.stream, track, this.members.get(id));
                }
            };
            track.addEventListener('unmute', notify);
            track.addEventListener('mute', notify);
            track.addEventListener('ended', notify);
            notify();
        };

        pc.onconnectionstatechange = () => {
            if (this.peers.get(id) !== entry) return;
            if (pc.connectionState === 'connected') {
                entry.disconnectedAt = 0;
                this.onPeerConnected(id, this.members.get(id));
                this.onState('connected');
            } else if (pc.connectionState === 'disconnected') {
                entry.disconnectedAt ||= Date.now();
                this.onState('reconnecting');
            } else if (pc.connectionState === 'failed' || pc.connectionState === 'closed') {
                this.closePeer(id);
                if (this.running) this.onState('reconnecting');
            }
        };

        return entry;
    }

    async offer(id, member, force = false) {
        const existing = this.peers.get(id);
        if (existing && !force) {
            if (
                (existing.pc.connectionState === 'connected' && !existing.disconnectedAt) ||
                (Date.now() - existing.created < 12000 && !existing.disconnectedAt) ||
                (existing.disconnectedAt && Date.now() - existing.disconnectedAt < 6000)
            ) {
                return;
            }
            this.closePeer(id);
        }

        let e = existing;
        if (!e || force) {
            if (e) this.closePeer(id);
            e = this.createPeerConnection(id, member.role, true);
        }

        try {
            const audio = this.localStream?.getAudioTracks()[0] || null;
            if (e.slots.audio?.sender) {
                e.slots.audio.direction = member.role === 'listener' ? 'sendonly' : 'sendrecv';
                await e.slots.audio.sender.replaceTrack(audio);
            }
            const video = this.localStream?.getVideoTracks()[0] || null;
            if (member.role !== 'listener' && this.speaker && this.videoAllowed && member.videoAllowed !== false) {
                if (!e.slots.video) {
                    e.slots.video = e.pc.addTransceiver(video || 'video', {
                        direction: 'sendrecv',
                        streams: video && this.localStream ? [this.localStream] : []
                    });
                } else {
                    e.slots.video.direction = 'sendrecv';
                    await e.slots.video.sender.replaceTrack(video);
                }
            }

            await e.pc.setLocalDescription(await e.pc.createOffer());
            await this.sendSignal(id, 'offer', {
                description: e.pc.localDescription.toJSON(),
                session: e.session
            });
        } catch (err) {
            this.closePeer(id);
            throw err;
        }
    }

    async flush(e) {
        const remaining = [];
        for (const item of e.pending.splice(0)) {
            if (item.session === e.remoteSession && e.pc.remoteDescription) {
                try { await e.pc.addIceCandidate(item.candidate); } catch (_) {}
            } else if (!e.remoteSession || item.session === e.remoteSession) {
                remaining.push(item);
            }
        }
        e.pending = remaining;
    }

    async handleSignalMessage(msg) {
        const id = msg.sender_id, p = msg.payload || {};
        if (!id || id === this.peerId) return;
        if (msg.type === 'bye') {
            this.members.delete(id);
            this.closePeer(id);
            return;
        }

        const member = this.remember(id, p.meta);
        if (!member) return;
        const offerer = this.offersTo(id, member.role);

        if (['join', 'presence', 'hello', 'request-offer', 'media-state'].includes(msg.type)) {
            if (msg.type === 'join') await this.sendSignal(id, 'hello', {});
            if (offerer) await this.offer(id, member, false);
            return;
        }

        if (msg.type === 'offer') {
            let e = this.peers.get(id);
            const pending = e?.pending || [];
            if (e) this.closePeer(id);
            e = this.createPeerConnection(id, member.role, false);
            e.remoteSession = p.session;
            e.pending = pending;

            await e.pc.setRemoteDescription(p.description);
            for (const t of e.pc.getTransceivers()) {
                const kind = t.receiver.track.kind;
                e.slots[kind] = t;
                if (kind === 'video' && (!this.videoAllowed || member.videoAllowed === false || !this.speaker)) {
                    t.direction = 'inactive';
                } else if (this.speaker && member.role !== 'listener') {
                    t.direction = 'sendrecv';
                    await t.sender.replaceTrack(this.localStream?.getTracks().find(track => track.kind === kind) || null);
                } else {
                    t.direction = kind === 'audio' ? 'recvonly' : 'inactive';
                }
            }
            await e.pc.setLocalDescription(await e.pc.createAnswer());
            await this.sendSignal(id, 'answer', {
                description: e.pc.localDescription.toJSON(),
                session: e.session,
                replyTo: p.session
            });
            await this.flush(e);
        } else if (msg.type === 'answer') {
            const e = this.peers.get(id);
            if (!e || e.session !== p.replyTo) return;
            e.remoteSession = p.session;
            if (e.pc.signalingState === 'have-local-offer') {
                await e.pc.setRemoteDescription(p.description);
            }
            await this.flush(e);
        } else if (msg.type === 'ice-candidate') {
            let e = this.peers.get(id);
            if (!e) e = this.createPeerConnection(id, member.role, offerer);
            if (!e) return;
            if (e.remoteSession === p.session && e.pc.remoteDescription) {
                try { await e.pc.addIceCandidate(p.candidate); } catch (_) {}
            } else {
                e.pending.push(p);
                if (e.pending.length > 100) e.pending.shift();
            }
        }
    }

    closePeer(id) {
        const e = this.peers.get(id);
        if (!e) return;
        this.peers.delete(id);
        try { e.pc.close(); } catch (_) {}
        this.onPeerDisconnected(id);
    }

    async publishMediaState() {
        if (this.running) {
            try { await this.sendSignal(null, 'media-state', {}); } catch (_) {}
        }
    }

    async addLocalVideoTrack(track) {
        if (!this.speaker || !this.videoAllowed || !this.running) {
            track.stop();
            throw Error('المداخلة غير نشطة');
        }
        if (!this.localStream) this.localStream = new MediaStream();
        for (const old of this.localStream.getVideoTracks()) {
            this.localStream.removeTrack(old);
            if (old !== track) old.stop();
        }
        this.localStream.addTrack(track);

        for (const [id, e] of this.peers.entries()) {
            if (e.role === 'listener') continue;
            const member = this.members.get(id) || { role: e.role, videoAllowed: true };
            if (!e.slots.video) {
                e.slots.video = e.pc.addTransceiver(track, {
                    direction: 'sendrecv',
                    streams: [this.localStream]
                });
            } else {
                e.slots.video.direction = 'sendrecv';
                await e.slots.video.sender.replaceTrack(track);
            }

            if (e.offerer || this.offersTo(id, e.role)) {
                e.offerer = true;
                await this.offer(id, member, true);
            } else {
                await this.sendSignal(id, 'request-offer', {});
            }
        }

        track.addEventListener('ended', () => this.publishMediaState());
        await this.publishMediaState();
    }

    async removeLocalVideoTrack() {
        for (const t of this.localStream?.getVideoTracks() || []) {
            this.localStream.removeTrack(t);
            t.stop();
        }
        await Promise.allSettled(
            [...this.peers.values()]
                .filter(e => e.slots.video?.sender)
                .map(e => e.slots.video.sender.replaceTrack(null))
        );
        await this.publishMediaState();
    }

    setMicrophoneMuted(muted) {
        this.microphoneMuted = muted;
        this.localStream?.getAudioTracks().forEach(t => t.enabled = !muted);
        this.publishMediaState();
    }
}

window.HadchiWebRTCEngine = HadchiWebRTCEngine;
