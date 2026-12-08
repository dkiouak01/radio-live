/* Room mesh: speakers exchange audio/video; audience receives audio & video streams. */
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
        this._signalQueue = Promise.resolve();
        this._mediaQueue = Promise.resolve();
    }

    get speaker() {
        return this.role !== 'listener';
    }

    get cameraOn() {
        return !!this.localStream?.getVideoTracks().some(
            t => t.readyState === 'live' && t.enabled
        );
    }

    metadata() {
        return {
            role: this.role,
            videoAllowed: this.speaker && this.videoAllowed,
            name: this.displayName,
            camera: this.cameraOn,
            micMuted: this.microphoneMuted
        };
    }

    _enqueueSignal(fn) {
        this._signalQueue = this._signalQueue
            .then(fn)
            .catch(err => {
                if (this.running) console.warn('Room signal error:', err);
            });
        return this._signalQueue;
    }

    _enqueueMedia(fn) {
        this._mediaQueue = this._mediaQueue
            .then(fn)
            .catch(err => {
                if (this.running) console.warn('Media op error:', err);
            });
        return this._mediaQueue;
    }

    _isPeerUsable(id, entry) {
        return !!(
            this.running &&
            entry &&
            this.peers.get(id) === entry &&
            entry.pc &&
            entry.pc.signalingState !== 'closed' &&
            entry.pc.connectionState !== 'closed'
        );
    }

    async start(constraints = { audio: true, video: false }) {
        if (this.running) return;
        this.running = true;

        try {
            if (this.speaker && (constraints.audio || constraints.video)) {
                if (!navigator.mediaDevices?.getUserMedia) {
                    throw new Error('يلزم HTTPS أو localhost لتشغيل الميكروفون.');
                }
                const stream = await navigator.mediaDevices.getUserMedia(constraints);
                if (!this.running) {
                    stream.getTracks().forEach(t => { try { t.stop(); } catch (_) {} });
                    return;
                }
                this.localStream = stream;
            }

            if (this.transport?.onSignal && this.transport?.sendSignal) {
                this._unsubscribe = this.transport.onSignal((msg) => {
                    if (!this.running || !msg) return;
                    if (msg.sender_id && msg.sender_id === this.peerId) return;
                    if (msg.room && msg.room !== this.roomName) return;
                    if (msg.target_id && msg.target_id !== this.peerId) return;
                    this._enqueueSignal(() => this.handleSignalMessage(msg));
                });
            } else {
                const res = await fetch(
                    `${this.signalingUrl}?room=${encodeURIComponent(this.roomName)}&latest=1`,
                    { cache: 'no-store' }
                );
                if (!res.ok) throw new Error('تعذر الوصول إلى خادم الاتصال');
                this.lastMessageId = Number((await res.json()).latest_id) || 0;
                this.pollTimer = setInterval(() => this.pollSignals(), 350);
            }

            if (!this.running) return;
            try { await this.sendSignal(null, 'join', {}); } catch (_) {}
            if (!this.running) return;

            this.heartbeatTimer = setInterval(() => this.heartbeat(), 5000);
            this.onState('connected');
            if (!this.transport?.onSignal) await this.pollSignals();
        } catch (e) {
            await this.stop();
            throw e;
        }
    }

    async stop() {
        const wasRunning = this.running;
        this.running = false;
        clearInterval(this.pollTimer);
        clearInterval(this.heartbeatTimer);
        this.pollTimer = null;
        this.heartbeatTimer = null;

        if (this._unsubscribe) {
            try { this._unsubscribe(); } catch (_) {}
            this._unsubscribe = null;
        }

        for (const id of [...this.peers.keys()]) {
            this.closePeer(id);
        }
        this.members.clear();

        if (this.localStream) {
            this.localStream.getTracks().forEach(t => {
                try { t.stop(); } catch (_) {}
            });
            this.localStream = null;
        }

        if (wasRunning) {
            try { await this.sendSignal(null, 'bye', {}); } catch (_) {}
        }
    }

    async sendSignal(target, type, payload) {
        if (!this.running && type !== 'bye') return { ok: false };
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
        if (!response.ok) throw new Error(`Signaling HTTP ${response.status}`);
        return response.json();
    }

    async heartbeat() {
        if (!this.running) return;
        for (const [id, member] of this.members.entries()) {
            if (Date.now() - member.seen > 30000) {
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
            if (!res.ok) throw new Error(`Signaling HTTP ${res.status}`);
            const data = await res.json();
            if (!this.running) return;
            for (const msg of data.messages || []) {
                if (!this.running) break;
                await this._enqueueSignal(() => this.handleSignalMessage(msg));
            }
            this.lastMessageId = Math.max(this.lastMessageId, Number(data.last_id) || 0);
        } catch (_) {
            if (this.running) this.onState('reconnecting');
        } finally {
            this.polling = false;
        }
    }

    compatible(role) {
        return ['broadcaster', 'caller', 'listener'].includes(role);
    }

    offersTo(id, role) {
        const priority = { broadcaster: 0, caller: 1, listener: 2 };
        return priority[this.role] < priority[role] || (this.role === role && String(this.peerId) < String(id));
    }

    remember(id, meta) {
        if (!meta || !this.compatible(meta.role)) return null;
        const previous = this.members.get(id);
        const member = { ...meta, seen: Date.now() };
        this.members.set(id, member);

        if (
            !previous ||
            previous.camera !== member.camera ||
            previous.micMuted !== member.micMuted ||
            previous.name !== member.name ||
            previous.role !== member.role
        ) {
            this.onMediaState(id, member);
        }
        return member;
    }

    _desiredAudioDirection(remoteRole) {
        if (this.speaker && remoteRole !== 'listener') return 'sendrecv';
        if (this.speaker && remoteRole === 'listener') return 'sendonly';
        if (!this.speaker && remoteRole !== 'listener') return 'recvonly';
        return 'inactive';
    }

    _desiredVideoDirection(remoteRole, remoteMeta = {}) {
        const canSendVideo = this.speaker && this.videoAllowed && remoteRole !== 'listener' && remoteMeta.videoAllowed !== false;
        const canRecvVideo = remoteRole !== 'listener';
        if (canSendVideo && canRecvVideo) return 'sendrecv';
        if (canSendVideo && !canRecvVideo) return 'sendonly';
        if (!canSendVideo && canRecvVideo) return 'recvonly';
        return 'inactive';
    }

    createPeerConnection(id, role, offerer = false) {
        if (this.peers.has(id)) {
            const cur = this.peers.get(id);
            if (this._isPeerUsable(id, cur)) return cur;
            this.closePeer(id);
        }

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
            session: Math.random().toString(36).slice(2)
        };
        this.peers.set(id, entry);

        if (offerer) {
            const remoteMeta = this.members.get(id) || {};
            const audioTrack = this.localStream?.getAudioTracks()[0] || null;
            entry.slots.audio = pc.addTransceiver(audioTrack || 'audio', {
                direction: this._desiredAudioDirection(role),
                streams: audioTrack && this.localStream ? [this.localStream] : []
            });

            const videoTrack = this.localStream?.getVideoTracks().find(t => t.readyState === 'live') || null;
            entry.slots.video = pc.addTransceiver(videoTrack || 'video', {
                direction: this._desiredVideoDirection(role, remoteMeta),
                streams: videoTrack && this.localStream ? [this.localStream] : []
            });
        }

        pc.onicecandidate = (e) => {
            if (e.candidate && this._isPeerUsable(id, entry)) {
                this.sendSignal(id, 'ice-candidate', {
                    candidate: e.candidate.toJSON(),
                    session: entry.session
                }).catch(() => {});
            }
        };

        pc.oniceconnectionstatechange = () => {
            if (!this._isPeerUsable(id, entry)) return;
            if (pc.iceConnectionState === 'connected' || pc.iceConnectionState === 'completed') {
                entry.disconnectedAt = 0;
                this.onState('connected');
            } else if (pc.iceConnectionState === 'failed') {
                this.onState('reconnecting');
            }
        };

        pc.ontrack = (e) => {
            if (!this._isPeerUsable(id, entry)) return;
            const track = e.track;
            if (!track) return;

            if (e.streams && e.streams[0]) {
                e.streams[0].getTracks().forEach(t => {
                    if (!entry.stream.getTracks().includes(t)) {
                        entry.stream.addTrack(t);
                    }
                });
            }
            if (!entry.stream.getTracks().includes(track)) {
                entry.stream.addTrack(track);
            }

            const notify = () => {
                if (this._isPeerUsable(id, entry)) {
                    const currentMember = this.members.get(id) || { role, name: '' };
                    this.onRemoteTrack(id, entry.stream, track, currentMember);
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
                entry.disconnectedAt = entry.disconnectedAt || Date.now();
                this.onState('reconnecting');
            } else if (pc.connectionState === 'failed' || pc.connectionState === 'closed') {
                this.closePeer(id);
                if (this.running) this.onState('reconnecting');
            }
        };

        return entry;
    }

    async offer(id, member, force = false) {
        if (!this.running) return;
        const existing = this.peers.get(id);
        if (existing && !force) {
            const healthy = this._isPeerUsable(id, existing) && existing.pc.connectionState === 'connected' && !existing.disconnectedAt;
            const recentlyCreated = this._isPeerUsable(id, existing) && Date.now() - existing.created < 10000 && !existing.disconnectedAt;
            const recentlyDisconnected = existing.disconnectedAt && Date.now() - existing.disconnectedAt < 5000;
            if (healthy || recentlyCreated || recentlyDisconnected) {
                return;
            }
        }

        if (existing) this.closePeer(id);
        if (!this.running) return;

        const e = this.createPeerConnection(id, member.role, true);
        if (!this._isPeerUsable(id, e)) return;

        try {
            const audioTrack = this.localStream?.getAudioTracks()[0] || null;
            if (e.slots.audio?.sender && this._isPeerUsable(id, e)) {
                e.slots.audio.direction = this._desiredAudioDirection(member.role);
                await e.slots.audio.sender.replaceTrack(audioTrack);
            }

            const videoTrack = this.localStream?.getVideoTracks().find(t => t.readyState === 'live') || null;
            if (e.slots.video?.sender && this._isPeerUsable(id, e)) {
                e.slots.video.direction = this._desiredVideoDirection(member.role, member);
                await e.slots.video.sender.replaceTrack(videoTrack);
            }

            if (!this._isPeerUsable(id, e)) return;
            if (e.pc.signalingState !== 'stable') {
                this.closePeer(id);
                return;
            }

            const offerDesc = await e.pc.createOffer();
            if (!this._isPeerUsable(id, e)) return;

            await e.pc.setLocalDescription(offerDesc);
            if (!this._isPeerUsable(id, e)) return;

            await this.sendSignal(id, 'offer', {
                description: e.pc.localDescription.toJSON(),
                session: e.session
            });
        } catch (err) {
            this.closePeer(id);
            if (this.running && err?.name !== 'InvalidStateError') {
                throw err;
            }
        }
    }

    async flush(e) {
        if (!e || !e.pc || e.pc.signalingState === 'closed') return;
        const remaining = [];
        for (const item of e.pending.splice(0)) {
            if (item.session === e.remoteSession && e.pc.remoteDescription && e.pc.signalingState !== 'closed') {
                try { await e.pc.addIceCandidate(item.candidate); } catch (_) {}
            } else if (!e.remoteSession || item.session === e.remoteSession) {
                remaining.push(item);
            }
        }
        e.pending = remaining;
    }

    async handleSignalMessage(msg) {
        const id = msg.sender_id;
        const p = msg.payload || {};
        if (!id || id === this.peerId || !this.running) return;

        if (msg.type === 'bye') {
            this.members.delete(id);
            this.closePeer(id);
            return;
        }

        const member = this.remember(id, p.meta);
        if (!member || !this.running) return;

        const offerer = this.offersTo(id, member.role);

        if (msg.type === 'request-offer') {
            await this.offer(id, member, true);
            return;
        }

        if (['join', 'presence', 'hello', 'media-state'].includes(msg.type)) {
            if (msg.type === 'join') {
                await this.sendSignal(id, 'hello', {});
            }
            if (offerer) {
                await this.offer(id, member, false);
            }
            return;
        }

        if (msg.type === 'offer') {
            let e = this.peers.get(id);
            const pending = e?.pending || [];
            if (e) this.closePeer(id);
            if (!this.running) return;

            e = this.createPeerConnection(id, member.role, false);
            if (!this._isPeerUsable(id, e)) return;
            e.remoteSession = p.session;
            e.pending = pending;

            await e.pc.setRemoteDescription(p.description);
            if (!this._isPeerUsable(id, e)) return;

            for (const t of e.pc.getTransceivers()) {
                const kind = t.receiver?.track?.kind || t.sender?.track?.kind;
                e.slots[kind] = t;
                if (kind === 'audio') {
                    t.direction = this._desiredAudioDirection(member.role);
                    const track = this.localStream?.getAudioTracks()[0] || null;
                    if (t.sender) await t.sender.replaceTrack(track);
                } else if (kind === 'video') {
                    t.direction = this._desiredVideoDirection(member.role, member);
                    const track = this.localStream?.getVideoTracks().find(tr => tr.readyState === 'live') || null;
                    if (t.sender) await t.sender.replaceTrack(track);
                }
            }

            if (!this._isPeerUsable(id, e)) return;
            const answerDesc = await e.pc.createAnswer();
            if (!this._isPeerUsable(id, e)) return;

            await e.pc.setLocalDescription(answerDesc);
            if (!this._isPeerUsable(id, e)) return;

            await this.sendSignal(id, 'answer', {
                description: e.pc.localDescription.toJSON(),
                session: e.session,
                replyTo: p.session
            });
            await this.flush(e);
        } else if (msg.type === 'answer') {
            const e = this.peers.get(id);
            if (!this._isPeerUsable(id, e) || e.session !== p.replyTo) return;
            e.remoteSession = p.session;
            if (e.pc.signalingState === 'have-local-offer') {
                await e.pc.setRemoteDescription(p.description);
            }
            await this.flush(e);
        } else if (msg.type === 'ice-candidate') {
            let e = this.peers.get(id);
            if (!e) e = this.createPeerConnection(id, member.role, offerer);
            if (!this._isPeerUsable(id, e)) return;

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
        return this._enqueueMedia(async () => {
            if (!this.speaker || !this.running) {
                try { track.stop(); } catch (_) {}
                throw new Error('المداخلة غير نشطة');
            }
            this.videoAllowed = true;

            if (!this.localStream) this.localStream = new MediaStream();
            for (const old of this.localStream.getVideoTracks()) {
                this.localStream.removeTrack(old);
                if (old !== track) {
                    try { old.stop(); } catch (_) {}
                }
            }
            track.enabled = true;
            this.localStream.addTrack(track);

            for (const id of [...this.peers.keys()]) {
                if (!this.running) break;
                const e = this.peers.get(id);
                if (!this._isPeerUsable(id, e)) {
                    this.closePeer(id);
                    continue;
                }

                const member = this.members.get(id) || { role: e.role, videoAllowed: true };
                const dir = this._desiredVideoDirection(member.role, member);

                try {
                    if (!e.slots.video) {
                        e.slots.video = e.pc.addTransceiver(track, {
                            direction: dir,
                            streams: [this.localStream]
                        });
                    } else {
                        e.slots.video.direction = dir;
                        if (e.slots.video.sender) {
                            await e.slots.video.sender.replaceTrack(track);
                        }
                    }

                    if (!this._isPeerUsable(id, e)) continue;
                    if (e.offerer || this.offersTo(id, e.role)) {
                        e.offerer = true;
                        await this.offer(id, member, true);
                    } else {
                        await this.sendSignal(id, 'request-offer', {});
                    }
                } catch (_) {}
            }

            track.addEventListener('ended', () => {
                if (this.running) this.publishMediaState();
            });

            await this.publishMediaState();
        });
    }

    async removeLocalVideoTrack() {
        return this._enqueueMedia(async () => {
            for (const t of this.localStream?.getVideoTracks() || []) {
                this.localStream.removeTrack(t);
                try { t.stop(); } catch (_) {}
            }

            await Promise.allSettled(
                [...this.peers.entries()].map(async ([id, e]) => {
                    if (!this._isPeerUsable(id, e) || !e.slots.video?.sender) return;
                    await e.slots.video.sender.replaceTrack(null);
                    const member = this.members.get(id) || { role: e.role };
                    e.slots.video.direction = this._desiredVideoDirection(e.role, member);
                })
            );

            await this.publishMediaState();
        });
    }

    setMicrophoneMuted(muted) {
        this.microphoneMuted = !!muted;
        this.localStream?.getAudioTracks().forEach(t => {
            t.enabled = !this.microphoneMuted;
        });
        this.publishMediaState();
    }
}

window.HadchiWebRTCEngine = HadchiWebRTCEngine;
