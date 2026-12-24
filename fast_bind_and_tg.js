/**
 * 钱包绑定丝滑提交流程 + Telegram 最快异步播报模块
 * 适用场景：消除全量状态同步阻塞、轮询等待延迟，实现本地秒响应与事件直推 TG。
 * 注意：请根据实际业务替换 getAdminTgConfig()、persistWalletBindRecord()、runOnChainCheckAsync() 等适配层实现。
 */

(function (global) {
  'use strict';

  const DEFAULT_CONFIG = {
    tgTimeoutMs: 4000,
    minTgIntervalMs: 120,
    maxTgRetries: 1,
  };

  let isBindingSubmitting = false;
  const tgSendQueue = [];
  let isFlushingTgQueue = false;
  let lastTgSentAt = 0;

  /**
   * 适配层钩子：默认从全局 ADMIN_TG_CONFIG 读取，可按需覆盖
   */
  const hooks = {
    getAdminTgConfig: () => {
      if (typeof global.ADMIN_TG_CONFIG === 'object' && global.ADMIN_TG_CONFIG !== null) {
        return global.ADMIN_TG_CONFIG;
      }
      return { botToken: '', chatId: '' };
    },
    showToast: (msg) => {
      if (typeof global.showToast === 'function') {
        global.showToast(msg);
      } else {
        console.log('[Toast]', msg);
      }
    },
    setSubmitButtonLoading: (loading) => {
      if (typeof global.setSubmitButtonLoading === 'function') {
        global.setSubmitButtonLoading(loading);
      }
    },
    resetBindInput: () => {
      if (typeof global.resetBindInput === 'function') {
        global.resetBindInput();
      }
    },
    upsertLocalBindRecord: (record) => {
      if (typeof global.upsertLocalBindRecord === 'function') {
        global.upsertLocalBindRecord(record);
      }
    },
    replaceLocalBindRecord: (tempId, savedRecord) => {
      if (typeof global.replaceLocalBindRecord === 'function') {
        global.replaceLocalBindRecord(tempId, savedRecord);
      }
    },
    patchBindRecordStatus: (recordId, patch) => {
      if (typeof global.patchBindRecordStatus === 'function') {
        global.patchBindRecordStatus(recordId, patch);
      }
    },
    persistWalletBindRecord: async (record) => {
      if (typeof global.persistWalletBindRecord === 'function') {
        return await global.persistWalletBindRecord(record);
      }
      return record;
    },
    runOnChainCheckAsync: async (record) => {
      if (typeof global.runOnChainCheckAsync === 'function') {
        return await global.runOnChainCheckAsync(record);
      }
      return null;
    },
    formatBindBroadcastText: (data) => {
      if (typeof global.formatBindBroadcastText === 'function') {
        return global.formatBindBroadcastText(data);
      }
      const timeStr = new Date(data.time || Date.now()).toLocaleString();
      const actionLabel = data.actionLabel || '已提交绑定';
      const lines = [
        '🔔 钱包绑定动态',
        `• 地址：${data.address}`,
        `• 状态：${actionLabel}`,
      ];
      if (data.userId) lines.push(`• 用户：${data.userId}`);
      if (data.note) lines.push(`• 备注：${data.note}`);
      lines.push(`• 时间：${timeStr}`);
      return lines.join('\n');
    },
  };

  function configureFastBindAndTg(customHooks = {}) {
    Object.assign(hooks, customHooks);
  }

  function isValidWalletAddress(addr) {
    if (!addr || typeof addr !== 'string') return false;
    const trimmed = addr.trim();
    const isEvm = /^0x[a-fA-F0-9]{40}$/.test(trimmed);
    const isTron = /^T[1-9A-HJ-NP-Za-km-z]{33}$/.test(trimmed);
    const isSolana = /^[1-9A-HJ-NP-Za-km-z]{32,44}$/.test(trimmed);
    return isEvm || isTron || isSolana || trimmed.length >= 20;
  }

  /**
   * 丝滑提交钱包绑定：乐观更新本地状态 + 即时异步触发 TG 播报 + 后台持久化与链上检测
   */
  async function submitWalletBindSmooth(walletAddress, extraPayload = {}) {
    if (isBindingSubmitting) {
      hooks.showToast('正在提交，请勿重复点击');
      return { ok: false, reason: 'duplicate_submit' };
    }

    const cleanAddr = (walletAddress || '').trim();
    if (!isValidWalletAddress(cleanAddr)) {
      hooks.showToast('请输入有效的钱包地址');
      return { ok: false, reason: 'invalid_address' };
    }

    isBindingSubmitting = true;
    hooks.setSubmitButtonLoading(true);

    const tempId = `temp_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;
    const nowIso = new Date().toISOString();
    const tempRecord = {
      id: tempId,
      address: cleanAddr,
      status: 'pending',
      syncState: 'syncing',
      createdAt: nowIso,
      ...extraPayload,
    };

    // 1. 立即局部更新 UI，避免等待全量状态同步（syncPromise）
    hooks.upsertLocalBindRecord(tempRecord);
    hooks.resetBindInput();
    hooks.showToast('已提交绑定，正在后台同步');

    // 2. 立即触发 TG 播报（fire-and-forget，不阻塞主交互与链上查询）
    triggerTgBroadcastFast({
      type: 'wallet_bind_submitted',
      actionLabel: '已提交绑定（审核/检测中）',
      address: cleanAddr,
      userId: extraPayload.userId || '',
      note: extraPayload.note || '',
      time: nowIso,
    });

    // 3. 后台异步完成持久化与链上重型检测
    runBackgroundBindTasks(tempRecord)
      .catch((err) => {
        console.error('[WalletBindBackgroundError]', err);
        hooks.patchBindRecordStatus(tempId, {
          status: 'error',
          syncState: 'failed',
          errorMessage: err && err.message ? err.message : '同步失败',
        });
        hooks.showToast('绑定同步异常，请稍后重试');
      })
      .finally(() => {
        isBindingSubmitting = false;
        hooks.setSubmitButtonLoading(false);
      });

    return { ok: true, tempId, record: tempRecord };
  }

  async function runBackgroundBindTasks(record) {
    const saved = await hooks.persistWalletBindRecord(record);
    const activeRecord = saved && typeof saved === 'object' ? saved : record;
    const activeId = activeRecord.id || record.id;

    if (saved && saved.id && saved.id !== record.id) {
      hooks.replaceLocalBindRecord(record.id, {
        ...saved,
        syncState: 'persisted',
      });
    } else {
      hooks.patchBindRecordStatus(activeId, { syncState: 'persisted' });
    }

    // 链上余额/地址校验独立异步执行，不阻塞绑定列表刷新
    hooks
      .runOnChainCheckAsync(activeRecord)
      .then((checkResult) => {
        if (checkResult && typeof checkResult === 'object') {
          hooks.patchBindRecordStatus(activeId, {
            ...checkResult,
            syncState: 'checked',
          });
        }
      })
      .catch((err) => {
        console.warn('[OnChainCheckAsyncWarn]', err);
      });
  }

  /**
   * 审核状态变更时也可直接调用，实现秒级播报
   */
  function notifyWalletAuditStatusFast(payload = {}) {
    triggerTgBroadcastFast({
      type: 'wallet_bind_audit',
      actionLabel: payload.actionLabel || payload.status || '审核状态已更新',
      address: payload.address || '',
      userId: payload.userId || '',
      note: payload.note || '',
      time: payload.time || new Date().toISOString(),
    });
  }

  /**
   * 极速播报入口：写入队列后立即唤醒发送循环，不依赖 setInterval 扫描
   */
  function triggerTgBroadcastFast(eventData = {}) {
    const cfg = hooks.getAdminTgConfig() || {};
    const botToken = (cfg.botToken || cfg.bot_token || '').trim();
    const chatId = String(cfg.chatId || cfg.chat_id || '').trim();

    if (!botToken || !chatId) {
      console.warn('[TG Broadcast] ADMIN_TG_CONFIG 未配置 botToken 或 chatId');
      return false;
    }

    const text = hooks.formatBindBroadcastText(eventData);
    tgSendQueue.push({
      botToken,
      chatId,
      text,
      retriesLeft: DEFAULT_CONFIG.maxTgRetries,
    });

    flushTgQueueImmediately();
    return true;
  }

  async function flushTgQueueImmediately() {
    if (isFlushingTgQueue) return;
    isFlushingTgQueue = true;

    try {
      while (tgSendQueue.length > 0) {
        const now = Date.now();
        const elapsed = now - lastTgSentAt;
        if (elapsed < DEFAULT_CONFIG.minTgIntervalMs) {
          await sleep(DEFAULT_CONFIG.minTgIntervalMs - elapsed);
        }

        const task = tgSendQueue.shift();
        if (!task) continue;

        lastTgSentAt = Date.now();
        const ok = await sendTelegramMessageWithTimeout(
          task.botToken,
          task.chatId,
          task.text,
          DEFAULT_CONFIG.tgTimeoutMs
        );

        if (!ok && task.retriesLeft > 0) {
          tgSendQueue.unshift({
            ...task,
            retriesLeft: task.retriesLeft - 1,
          });
          await sleep(300);
        }
      }
    } finally {
      isFlushingTgQueue = false;
      if (tgSendQueue.length > 0) {
        flushTgQueueImmediately();
      }
    }
  }

  async function sendTelegramMessageWithTimeout(botToken, chatId, text, timeoutMs) {
    const controller = typeof AbortController !== 'undefined' ? new AbortController() : null;
    const timer = controller
      ? setTimeout(() => controller.abort(), timeoutMs)
      : null;

    const endpoint = `https://api.telegram.org/bot${encodeURIComponent(botToken)}/sendMessage`;
    const payload = {
      chat_id: chatId,
      text: String(text).slice(0, 4096),
      disable_web_page_preview: true,
    };

    try {
      const fetchOptions = {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
        keepalive: true,
      };
      if (controller) {
        fetchOptions.signal = controller.signal;
      }

      const resp = await fetch(endpoint, fetchOptions);
      if (!resp.ok) {
        const errText = await resp.text().catch(() => '');
        console.error('[TG Send HTTP Error]', resp.status, errText);
        return false;
      }
      return true;
    } catch (err) {
      console.error('[TG Send Network/Timeout Error]', err);
      return false;
    } finally {
      if (timer) clearTimeout(timer);
    }
  }

  function sleep(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }

  global.FastBindAndTg = {
    configure: configureFastBindAndTg,
    submitWalletBindSmooth,
    notifyWalletAuditStatusFast,
    triggerTgBroadcastFast,
    isValidWalletAddress,
  };
})(typeof window !== 'undefined' ? window : globalThis);
