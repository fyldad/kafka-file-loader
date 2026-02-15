(function () {
  'use strict';

  const API_BASE = 'http://localhost:8081'; // e.g. '' for same origin or 'http://localhost:8080'
  const USE_MOCK = false; // set false when using a real backend

  const els = {
    bootstrap: document.getElementById('bootstrap'),
    clientId: document.getElementById('client-id'),
    username: document.getElementById('username'),
    password: document.getElementById('password'),
    btnConnect: document.getElementById('btn-connect'),
    connectionStatus: document.getElementById('connection-status'),
    topicSection: document.getElementById('topic-section'),
    topicSelect: document.getElementById('topic-select'),
    messageFilter: document.getElementById('message-filter'),
    downloadSection: document.getElementById('download-section'),
    filePath: document.getElementById('file-path'),
    btnStart: document.getElementById('btn-start'),
    downloadStatus: document.getElementById('download-status'),
  };

  function setStatus(el, text, type) {
    el.textContent = text || '';
    el.className = 'status' + (type ? ' ' + type : '');
  }

  function setLoading(btn, loading) {
    btn.classList.toggle('loading', loading);
    btn.disabled = loading;
  }

  async function connect() {
    const bootstrap = (els.bootstrap.value || '').trim();
    if (!bootstrap) {
      setStatus(els.connectionStatus, 'Enter bootstrap servers.', 'error');
      els.bootstrap.focus();
      return;
    }

    setStatus(els.connectionStatus, '');
    setLoading(els.btnConnect, true);

    try {
      if (USE_MOCK) {
        await new Promise((r) => setTimeout(r, 1200));
        setStatus(els.connectionStatus, 'Connected.', 'success');
        els.topicSection.classList.remove('hidden');
        await loadTopicsMock();
        return;
      }

      const res = await fetch(API_BASE + '/api/connect', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          bootstrapServers: bootstrap,
          clientId: (els.clientId.value || 'kafka-downloader').trim(),
          username: (els.username.value || '').trim() || undefined,
          password: (els.password.value || '').trim() || undefined,
        }),
      });

      if (!res.ok) {
        const err = await res.json().catch(() => ({}));
        throw new Error(err.message || res.statusText || 'Connection failed');
      }

      setStatus(els.connectionStatus, 'Connected.', 'success');
      els.topicSection.classList.remove('hidden');
      await loadTopics(res);
    } catch (e) {
      setStatus(els.connectionStatus, e.message || 'Connection failed.', 'error');
    } finally {
      setLoading(els.btnConnect, false);
    }
  }

  async function loadTopics(res) {
    els.topicSelect.innerHTML = '<option value="">Loading topics…</option>';
    els.topicSelect.disabled = true;
    els.downloadSection.classList.add('hidden');
    const topics = await res.json();
    renderTopicOptions(topics);
    els.topicSelect.disabled = false;
  }

  async function loadTopicsMock() {
    els.topicSelect.innerHTML = '<option value="">Loading topics…</option>';
    els.topicSelect.disabled = true;
    els.downloadSection.classList.add('hidden');

    await new Promise((r) => setTimeout(r, 600));
    const mockTopics = ['orders', 'events', 'logs', 'metrics', 'alerts'];
    renderTopicOptions(mockTopics);
    els.topicSelect.disabled = false;
  }

  function renderTopicOptions(topics) {
    els.topicSelect.innerHTML = '<option value="">Select a topic…</option>';
    topics.forEach((t) => {
      const name = typeof t === 'string' ? t : (t.name || t);
      const opt = document.createElement('option');
      opt.value = name;
      opt.textContent = name;
      els.topicSelect.appendChild(opt);
    });
  }

  function onTopicChange() {
    const topic = (els.topicSelect.value || '').trim();
    if (!topic) {
      els.downloadSection.classList.add('hidden');
      els.btnStart.disabled = true;
      return;
    }
    els.downloadSection.classList.remove('hidden');
    els.filePath.value = '';
    els.btnStart.disabled = true;
    setStatus(els.downloadStatus, '');
    els.filePath.focus();
  }

  function onFilePathInput() {
    const path = (els.filePath.value || '').trim();
    els.btnStart.disabled = !path;
  }

  async function startDownload() {
    const topic = (els.topicSelect.value || '').trim();
    const filePath = (els.filePath.value || '').trim();
    const filterText = (els.messageFilter.value || '').trim() || undefined;
    if (!topic || !filePath) return;

    setStatus(els.downloadStatus, '');
    setLoading(els.btnStart, true);

    try {
      if (USE_MOCK) {
        setStatus(els.downloadStatus, 'Writing to file…', 'success');
        await new Promise((r) => setTimeout(r, 2000));
        const filterNote = filterText ? ' (filter: "' + filterText + '")' : '';
        setStatus(els.downloadStatus, 'Download started. Writing to ' + filePath + filterNote, 'success');
        setLoading(els.btnStart, false);
        return;
      }

      const filterText = (els.messageFilter.value || '').trim() || undefined;
      const res = await fetch(API_BASE + '/api/download', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ topic, filePath, filterText }),
      });

      if (!res.ok) {
        const err = await res.json().catch(() => ({}));
        throw new Error(err.message || res.statusText || 'Download failed');
      }

      setStatus(els.downloadStatus, 'Download finished. Loaded to ' + filePath, 'success');
    } catch (e) {
      setStatus(els.downloadStatus, e.message || 'Download failed.', 'error');
    } finally {
      setLoading(els.btnStart, false);
    }
  }

  els.btnConnect.addEventListener('click', connect);
  els.topicSelect.addEventListener('change', onTopicChange);
  els.filePath.addEventListener('input', onFilePathInput);
  els.filePath.addEventListener('keydown', function (e) {
    if (e.key === 'Enter') startDownload();
  });
  els.btnStart.addEventListener('click', startDownload);

  onTopicChange();
})();
