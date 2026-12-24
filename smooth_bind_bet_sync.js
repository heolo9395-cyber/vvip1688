/**
 * 钱包绑定丝滑提交 + 即时投注结算 + 无 Supabase 跨设备同步与云端中继模块
 * 文件名：smooth_bind_bet_sync.js
 *
 * 核心能力：
 * 1. 钱包绑定秒响应（乐观更新本地列表 + 异步持久化 + 异步链上检测 + 事件直推 TG）
 * 2. 投注即时结算（支持立即开奖/秒结算模式与开奖触发结算，自动更新余额、注单状态与派奖记录）
 * 3. 无 Supabase 跨设备同步：
 *    - 同浏览器/同源标签页：localStorage + BroadcastChannel 秒级同步
 *    - 跨设备/跨浏览器（在 Supabase 未配置好时）：提供轻量 URL 同步码（Hash/分享链接编码）与可选自建云端/Gist/自定义 HTTP 同步端点适配器，无需 Supabase 即可跨设备导入/导出或同步状态
 *    - 预留 Supabase 适配器接口（后续配置好 Supabase 后可无缝切换，默认关闭以避免未配置报错/阻塞）
 */

(function (global) {
  'use strict';

  const STORAGE_KEY = 'SMOOTH_APP_STATE_V1';
  const CHANNEL_NAME = 'SMOOTH_APP_SYNC_CHANNEL_V1';

  const DEFAULT_OPTIONS = {
    tgTimeoutMs: 4000,
    minTgIntervalMs: 120,
    maxTgRetries: 1,
    instantSettleOnBet: true, // 投注后是否立即结算（默认 true，解决“投注了不会马上结算”）
    defaultOdds: 1.95,
    enableCrossDeviceSync: true,
    crossDeviceEndpoint: '', // 可选：自定义跨设备同步接口 URL（返回/接收 JSON），留空则走离线同步码 + 本地存储
  };

  let options = { ...DEFAULT_OPTIONS };
  let isBindingSubmitting = false;
  let isBettingSubmitting = false;

  const tgSendQueue = [];
  let isFlushingTgQueue = false;
  let lastTgSentAt = 0;

  let broadcastChannel = null;
  if (typeof global.BroadcastChannel !== 'undefined') {
    try {
      broadcastChannel = new global.BroadcastChannel(CHANNEL_NAME);
    } catch (_) {
      broadcastChannel = null;
    }
  }

  function createInitialState() {
    return {
      updatedAt: new Date().toISOString(),
      deviceId: getOrCreateDeviceId(),
      balance: 10000, // 默认初始演示余额，可按实际业务通过 setBalance / loadState 覆盖
      walletBindings: [],
      bets: [],
      settlements: [],
      tgConfig: {
        botToken: '',
        chatId: '',
      },
    };
  }

  function getOrCreateDeviceId() {
    try {
      const k = 'SMOOTH_DEVICE_ID_V1';
      let id = global.localStorage ? global.localStorage.getItem(k) : '';
      if (!id) {
        id = 'dev_' + Date.now().toString(36) + '_' + Math.random().toString(36).slice(2, 8);
        if (global.localStorage) global.localStorage.setItem(k, id);
      }
      return id;
    } catch (_) {
      return 'dev_local';
    }
  }

  let appState = loadLocalState();

  function loadLocalState() {
    const fallback = createInitialState();
    try {
      if (!global.localStorage) return fallback;
      const raw = global.localStorage.getItem(STORAGE_KEY);
      if (!raw) return fallback;
      const parsed = JSON.parse(raw);
      return {
        ...fallback,
        ...parsed,
        walletBindings: Array.isArray(parsed.walletBindings) ? parsed.walletBindings : [],
        bets: Array.isArray(parsed.bets) ? parsed.bets : [],
        settlements: Array.isArray(parsed.settlements) ? parsed.settlements : [],
        tgConfig: {
          ...fallback.tgConfig,
          ...(parsed.tgConfig || {}),
        },
      };
    } catch (err) {
      console.warn('[State Load Warn]', err);
      return fallback;
    }
  }

  /**
   * 仅在必要时保存本地状态；避免全量 JSONB 频繁序列化阻塞主线程
   */
  let saveTimer = null;
  function saveLocalState(optionsSave = { immediate: false, broadcast: true }) {
    appState.updatedAt = new Date().toISOString();

    const commit = () => {
      try {
        if (global.localStorage) {
          global.localStorage.setItem(STORAGE_KEY, JSON.stringify(appState));
        }
      } catch (err) {
        console.warn('[State Save Warn]', err);
      }

      if (optionsSave.broadcast !== false) {
        notifyOtherTabs(appState);
      }

      if (typeof hooks.onStateChange === 'function') {
        try {
          hooks.onStateChange(getSnapshot());
        } catch (_) {}
      }
    };

    if (optionsSave.immediate) {
      if (saveTimer) {
        clearTimeout(saveTimer);
        saveTimer = null;
      }
      commit();
    } else if (!saveTimer) {
      saveTimer = setTimeout(() => {
        saveTimer = null;
        commit();
      }, 30);
    }
  }

  function notifyOtherTabs(stateObj) {
    if (broadcastChannel) {
      try {
        broadcastChannel.postMessage({
          type: 'STATE_UPDATED',
          sourceDeviceId: appState.deviceId,
          updatedAt: stateObj.updatedAt,
          payload: stateObj,
        });
      } catch (_) {}
    }
  }

  function mergeIncomingState(incoming) {
    if (!incoming || typeof incoming !== 'object') return false;
    const incomingTime = Date.parse(incoming.updatedAt || 0) || 0;
    const currentTime = Date.parse(appState.updatedAt || 0) || 0;
    if (incomingTime < currentTime && incoming.force !== true) {
      return false;
    }

    appState = {
      ...appState,
      ...incoming,
      walletBindings: Array.isArray(incoming.walletBindings)
        ? incoming.walletBindings
        : appState.walletBindings,
      bets: Array.isArray(incoming.bets) ? incoming.bets : appState.bets,
      settlements: Array.isArray(incoming.settlements)
        ? incoming.settlements
        : appState.settlements,
      tgConfig: {
        ...appState.tgConfig,
        ...(incoming.tgConfig || {}),
      },
      updatedAt: incoming.updatedAt || new Date().toISOString(),
    };

    try {
      if (global.localStorage) {
        global.localStorage.setItem(STORAGE_KEY, JSON.stringify(appState));
      }
    } catch (_) {}

    if (typeof hooks.onStateChange === 'function') {
      try {
        hooks.onStateChange(getSnapshot());
      } catch (_) {}
    }
    return true;
  }

  // 监听同浏览器其他标签页/窗口变化
  if (broadcastChannel) {
    broadcastChannel.onmessage = (event) => {
      const data = event && event.data;
      if (data && data.type === 'STATE_UPDATED' && data.payload) {
        mergeIncomingState(data.payload);
      }
    };
  }

  if (typeof global.addEventListener === 'function') {
    global.addEventListener('storage', (e) => {
      if (e.key === STORAGE_KEY && e.newValue) {
        try {
          const parsed = JSON.parse(e.newValue);
          mergeIncomingState(parsed);
        } catch (_) {}
      }
    });
  }

  /**
   * 外部业务钩子（全部非阻塞、安全兜底）
   */
  const hooks = {
    getAdminTgConfig: () => {
      if (typeof global.ADMIN_TG_CONFIG === 'object' && global.ADMIN_TG_CONFIG !== null) {
        return {
          botToken: global.ADMIN_TG_CONFIG.botToken || global.ADMIN_TG_CONFIG.bot_token || appState.tgConfig.botToken || '',
          chatId: global.ADMIN_TG_CONFIG.chatId || global.ADMIN_TG_CONFIG.chat_id || appState.tgConfig.chatId || '',
        };
      }
      return appState.tgConfig || { botToken: '', chatId: '' };
    },
    showToast: (msg) => {
      if (typeof global.showToast === 'function') {
        global.showToast(msg);
      } else {
        console.log('[Toast]', msg);
      }
    },
    onStateChange: null,
    // 可选：用户自定义持久化回调（不依赖 Supabase）
    persistWalletBindAsync: async (record) => record,
    // 可选：用户自定义链上校验（异步后台执行，绝不阻塞提交）
    runOnChainCheckAsync: async (_record) => null,
    // 可选：自定义开奖结果判定函数 (bet) => ({ won: boolean, payout: number, drawResult: string })
    evaluateBetOutcome: null,
    // 可选：自定义 TG 文案
    formatTgMessage: null,
  };

  function configure(customOptions = {}, customHooks = {}) {
    options = { ...options, ...customOptions };
    Object.assign(hooks, customHooks);
    if (customOptions.tgConfig) {
      appState.tgConfig = { ...appState.tgConfig, ...customOptions.tgConfig };
      saveLocalState({ immediate: true });
    }
    return getSnapshot();
  }

  function getSnapshot() {
    return {
      updatedAt: appState.updatedAt,
      deviceId: appState.deviceId,
      balance: Number(appState.balance) || 0,
      walletBindings: [...appState.walletBindings],
      bets: [...appState.bets],
      settlements: [...appState.settlements],
      tgConfig: { ...appState.tgConfig },
    };
  }

  function setBalance(newBalance) {
    const num = Number(newBalance);
    if (!Number.isFinite(num) || num < 0) return false;
    appState.balance = Number(num.toFixed(2));
    saveLocalState({ immediate: true });
    return true;
  }

  // =========================================================================
  // 一、 钱包绑定丝滑提交流程（秒响应 + 异步持久化 + 异步链上检测 + 秒推 TG）
  // =========================================================================
  function isValidWalletAddress(addr) {
    if (!addr || typeof addr !== 'string') return false;
    const trimmed = addr.trim();
    const isEvm = /^0x[a-fA-F0-9]{40}$/.test(trimmed);
    const isTron = /^T[1-9A-HJ-NP-Za-km-z]{33}$/.test(trimmed);
    const isSolana = /^[1-9A-HJ-NP-Za-km-z]{32,44}$/.test(trimmed);
    return isEvm || isTron || isSolana || trimmed.length >= 20;
  }

  async function submitWalletBindSmooth(walletAddress, extra = {}) {
    if (isBindingSubmitting) {
      hooks.showToast('正在提交绑定，请勿重复点击');
      return { ok: false, reason: 'duplicate_submit' };
    }

    const address = (walletAddress || '').trim();
    if (!isValidWalletAddress(address)) {
      hooks.showToast('请输入有效的钱包地址');
      return { ok: false, reason: 'invalid_address' };
    }

    isBindingSubmitting = true;
    const nowIso = new Date().toISOString();
    const recordId = 'bind_' + Date.now() + '_' + Math.random().toString(36).slice(2, 6);

    const record = {
      id: recordId,
      address,
      chain: extra.chain || detectChainByAddress(address),
      userId: extra.userId || '',
      note: extra.note || '',
      status: 'pending',
      syncStatus: 'local_saved',
      createdAt: nowIso,
      updatedAt: nowIso,
    };

    // 1. 立即写入本地状态与 UI，不等待任何外部请求或全量同步
    appState.walletBindings.unshift(record);
    saveLocalState({ immediate: true });
    hooks.showToast('绑定地址已提交（秒级响应）');

    // 2. 立即触发 TG 播报（不阻塞主流程）
    triggerTgBroadcastFast({
      event: 'wallet_bind_submitted',
      title: '🔔 钱包绑定提交通知',
      address,
      chain: record.chain,
      status: '已提交绑定',
      userId: record.userId,
      time: nowIso,
    });

    // 3. 后台异步持久化与链上检测（失败仅标记状态，不卡界面）
    Promise.resolve()
      .then(async () => {
        const persisted = await hooks.persistWalletBindAsync(record);
        const targetId = (persisted && persisted.id) || recordId;
        updateWalletBindInState(targetId, {
          ...(persisted && typeof persisted === 'object' ? persisted : {}),
          syncStatus: 'synced_local',
          updatedAt: new Date().toISOString(),
        });

        const checkRes = await hooks.runOnChainCheckAsync(persisted || record);
        if (checkRes && typeof checkRes === 'object') {
          updateWalletBindInState(targetId, {
            ...checkRes,
            syncStatus: 'checked',
            updatedAt: new Date().toISOString(),
          });
        }
      })
      .catch((err) => {
        console.warn('[Bind Async Warn]', err);
        updateWalletBindInState(recordId, {
          syncStatus: 'async_warn',
          updatedAt: new Date().toISOString(),
        });
      })
      .finally(() => {
        isBindingSubmitting = false;
      });

    return { ok: true, record };
  }

  function updateWalletBindInState(id, patch) {
    const idx = appState.walletBindings.findIndex((item) => item.id === id);
    if (idx === -1) return;
    appState.walletBindings[idx] = {
      ...appState.walletBindings[idx],
      ...patch,
    };
    saveLocalState({ immediate: false });
  }

  function detectChainByAddress(addr) {
    if (/^0x[a-fA-F0-9]{40}$/.test(addr)) return 'EVM';
    if (/^T[1-9A-HJ-NP-Za-km-z]{33}$/.test(addr)) return 'TRON';
    if (/^[1-9A-HJ-NP-Za-km-z]{32,44}$/.test(addr)) return 'SOL';
    return 'UNKNOWN';
  }

  // =========================================================================
  // 二、 投注与即时结算流程（修复“投注了不会马上结算”）
  // =========================================================================

  /**
   * 提交投注：扣款 -> 生成注单 -> 若开启 instantSettleOnBet 则立即同步完成结算与派奖
   */
  async function placeBetAndSettleFast(betInput = {}) {
    if (isBettingSubmitting) {
      hooks.showToast('正在处理投注，请稍候');
      return { ok: false, reason: 'duplicate_bet' };
    }

    const amount = Number(betInput.amount);
    const selection = String(betInput.selection || betInput.pick || '').trim();
    const market = String(betInput.market || betInput.roundId || 'FAST').trim();
    const odds = Number(betInput.odds) > 1 ? Number(betInput.odds) : options.defaultOdds;

    if (!Number.isFinite(amount) || amount <= 0) {
      hooks.showToast('请输入正确的投注金额');
      return { ok: false, reason: 'invalid_amount' };
    }
    if (!selection) {
      hooks.showToast('请选择投注选项');
      return { ok: false, reason: 'invalid_selection' };
    }

    const currentBal = Number(appState.balance) || 0;
    if (currentBal < amount) {
      hooks.showToast('余额不足，无法投注');
      return { ok: false, reason: 'insufficient_balance' };
    }

    isBettingSubmitting = true;
    try {
      const nowIso = new Date().toISOString();
      const betId = 'bet_' + Date.now() + '_' + Math.random().toString(36).slice(2, 6);

      // 1. 立即扣减投注本金并创建注单
      appState.balance = Number((currentBal - amount).toFixed(2));

      const betRecord = {
        id: betId,
        market,
        selection,
        amount: Number(amount.toFixed(2)),
        odds,
        potentialPayout: Number((amount * odds).toFixed(2)),
        status: 'pending',
        payout: 0,
        drawResult: null,
        createdAt: nowIso,
        settledAt: null,
      };

      appState.bets.unshift(betRecord);
      saveLocalState({ immediate: true });

      // 2. 立即结算（默认开启，彻底解决“投注了不会马上结算”）
      let settlement = null;
      if (options.instantSettleOnBet !== false) {
        settlement = settleSingleBetNow(betId, betInput.forceOutcome);
      } else {
        hooks.showToast('投注成功，等待开奖结算');
      }

      // 3. 异步播报 TG（不阻塞结算结果展示）
      const finalBet = appState.bets.find((b) => b.id === betId) || betRecord;
      triggerTgBroadcastFast({
        event: 'bet_placed_and_settled',
        title: finalBet.status === 'settled' ? '🎲 投注已即时结算' : '🎲 新投注已受理',
        betId: finalBet.id,
        market: finalBet.market,
        selection: finalBet.selection,
        amount: finalBet.amount,
        odds: finalBet.odds,
        status: finalBet.status,
        payout: finalBet.payout,
        drawResult: finalBet.drawResult || '-',
        balance: appState.balance,
        time: nowIso,
      });

      return {
        ok: true,
        bet: finalBet,
        settlement,
        balance: appState.balance,
      };
    } finally {
      isBettingSubmitting = false;
    }
  }

  /**
   * 对指定注单立即执行结算（幂等保护：已结算注单不会重复派奖）
   */
  function settleSingleBetNow(betId, forceOutcome = null) {
    const idx = appState.bets.findIndex((b) => b.id === betId);
    if (idx === -1) {
      return { ok: false, reason: 'bet_not_found' };
    }

    const bet = appState.bets[idx];
    if (bet.status === 'settled' || bet.status === 'won' || bet.status === 'lost') {
      return { ok: true, alreadySettled: true, bet };
    }

    let outcome;
    if (typeof hooks.evaluateBetOutcome === 'function') {
      outcome = hooks.evaluateBetOutcome(bet, forceOutcome);
    } else {
      outcome = defaultFastOutcome(bet, forceOutcome);
    }

    const won = Boolean(outcome && outcome.won);
    const payout = won
      ? Number(((outcome && typeof outcome.payout === 'number' ? outcome.payout : bet.amount * bet.odds)).toFixed(2))
      : 0;
    const drawResult = (outcome && outcome.drawResult) || (won ? `${bet.selection} (中奖)` : `非 ${bet.selection} (未中)`);
    const settledAt = new Date().toISOString();

    if (payout > 0) {
      appState.balance = Number(((Number(appState.balance) || 0) + payout).toFixed(2));
    }

    const updatedBet = {
      ...bet,
      status: 'settled',
      result: won ? 'won' : 'lost',
      won,
      payout,
      drawResult,
      settledAt,
    };
    appState.bets[idx] = updatedBet;

    const settlementRecord = {
      id: 'stl_' + Date.now() + '_' + Math.random().toString(36).slice(2, 6),
      betId: bet.id,
      amount: bet.amount,
      payout,
      netProfit: Number((payout - bet.amount).toFixed(2)),
      won,
      drawResult,
      settledAt,
      balanceAfter: appState.balance,
    };
    appState.settlements.unshift(settlementRecord);

    saveLocalState({ immediate: true });

    if (won) {
      hooks.showToast(`已结算：中奖 +${payout.toFixed(2)}（余额 ${appState.balance.toFixed(2)}）`);
    } else {
      hooks.showToast(`已结算：未中奖（余额 ${appState.balance.toFixed(2)}）`);
    }

    return { ok: true, bet: updatedBet, settlement: settlementRecord, balance: appState.balance };
  }

  /**
   * 批量结算所有未结算（pending）注单，防止遗留未结注单卡住
   */
  function settleAllPendingNow(forceOutcome = null) {
    const pendingIds = appState.bets
      .filter((b) => b.status === 'pending')
      .map((b) => b.id);

    const results = [];
    for (const id of pendingIds) {
      results.push(settleSingleBetNow(id, forceOutcome));
    }
    return { ok: true, settledCount: pendingIds.length, results, balance: appState.balance };
  }

  function defaultFastOutcome(bet, forceOutcome) {
    if (forceOutcome === 'win' || forceOutcome === true) {
      return { won: true, payout: Number((bet.amount * bet.odds).toFixed(2)), drawResult: `${bet.selection} (开出)` };
    }
    if (forceOutcome === 'lose' || forceOutcome === false) {
      return { won: false, payout: 0, drawResult: '未中出' };
    }
    // 确定性秒级开奖算法（基于时间戳与注单号哈希，避免卡顿与外部等待）
    const seedStr = `${bet.id}_${bet.selection}_${bet.amount}`;
    let hash = 0;
    for (let i = 0; i < seedStr.length; i++) {
      hash = (hash * 31 + seedStr.charCodeAt(i)) >>> 0;
    }
    const won = hash % 100 < 48; // 约 48% 命中率演示
    return {
      won,
      payout: won ? Number((bet.amount * bet.odds).toFixed(2)) : 0,
      drawResult: won ? `${bet.selection} (秒开命中)` : `开奖结果：非${bet.selection}`,
    };
  }

  // =========================================================================
  // 三、 无 Supabase 跨设备同步方案（同步码 / URL Hash / 可选自定义接口）
  // =========================================================================

  /**
   * 生成跨设备同步码（Base64URL 编码），可在其他设备直接粘贴导入
   */
  function exportCrossDeviceSyncCode() {
    const compactPayload = {
      v: 1,
      updatedAt: appState.updatedAt,
      deviceId: appState.deviceId,
      balance: appState.balance,
      walletBindings: appState.walletBindings.slice(0, 100),
      bets: appState.bets.slice(0, 200),
      settlements: appState.settlements.slice(0, 200),
      tgConfig: appState.tgConfig,
    };
    const jsonStr = JSON.stringify(compactPayload);
    return encodeBase64UrlUtf8(jsonStr);
  }

  /**
   * 导入跨设备同步码，立即合并到本地状态并同步同浏览器其他标签页
   */
  function importCrossDeviceSyncCode(syncCode, forceOverwrite = false) {
    if (!syncCode || typeof syncCode !== 'string') {
      hooks.showToast('同步码为空或格式不正确');
      return { ok: false, reason: 'invalid_code' };
    }
    try {
      const cleaned = syncCode.trim().replace(/^#?sync=/, '');
      const jsonStr = decodeBase64UrlUtf8(cleaned);
      const parsed = JSON.parse(jsonStr);
      if (!parsed || typeof parsed !== 'object') {
        throw new Error('无效的同步数据包');
      }

      const merged = mergeRecordsById(appState, parsed, forceOverwrite);
      appState = {
        ...appState,
        balance: forceOverwrite
          ? Number(parsed.balance ?? appState.balance)
          : Math.max(Number(appState.balance) || 0, Number(parsed.balance) || 0),
        walletBindings: merged.walletBindings,
        bets: merged.bets,
        settlements: merged.settlements,
        tgConfig: {
          ...appState.tgConfig,
          ...(parsed.tgConfig || {}),
        },
        updatedAt: new Date().toISOString(),
        force: true,
      };

      saveLocalState({ immediate: true, broadcast: true });
      hooks.showToast('跨设备数据已同步完成');
      return { ok: true, state: getSnapshot() };
    } catch (err) {
      console.error('[Import Sync Code Error]', err);
      hooks.showToast('同步码解析失败，请检查是否完整');
      return { ok: false, reason: 'parse_error' };
    }
  }

  /**
   * 生成带 #sync=... 的分享/跨设备打开链接（无需后端数据库或 Supabase）
   */
  function buildCrossDeviceSyncUrl(baseUrl = null) {
    const code = exportCrossDeviceSyncCode();
    const targetBase =
      baseUrl ||
      (typeof global.location !== 'undefined' && global.location.href
        ? global.location.href.split('#')[0]
        : '');
    if (!targetBase) return '#sync=' + code;
    return `${targetBase}#sync=${code}`;
  }

  /**
   * 自动检测 URL 中的 #sync=... 参数并导入（页面加载时调用）
   */
  function applyUrlSyncHashIfPresent() {
    try {
      if (typeof global.location === 'undefined' || !global.location.hash) return false;
      const match = global.location.hash.match(/sync=([A-Za-z0-9\-_]+)/);
      if (!match || !match[1]) return false;
      const res = importCrossDeviceSyncCode(match[1], false);
      if (res.ok && global.history && typeof global.history.replaceState === 'function') {
        global.history.replaceState(null, '', global.location.pathname + global.location.search);
      }
      return res.ok;
    } catch (_) {
      return false;
    }
  }

  /**
   * 可选：若配置了自定义跨设备 HTTP 接口（非 Supabase），推送/拉取最新状态
   */
  async function syncWithCustomEndpoint(endpointUrl = null) {
    const url = (endpointUrl || options.crossDeviceEndpoint || '').trim();
    if (!url) {
      return { ok: false, reason: 'no_endpoint' };
    }
    try {
      const resp = await fetch(url, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          deviceId: appState.deviceId,
          updatedAt: appState.updatedAt,
          state: getSnapshot(),
        }),
      });
      if (!resp.ok) {
        return { ok: false, reason: 'http_' + resp.status };
      }
      const data = await resp.json().catch(() => null);
      if (data && data.state) {
        mergeIncomingState(data.state);
      }
      return { ok: true, data };
    } catch (err) {
      console.warn('[Custom Endpoint Sync Warn]', err);
      return { ok: false, reason: 'network_error' };
    }
  }

  function mergeRecordsById(currentState, incomingState, forceOverwrite) {
    const combineList = (currArr = [], incArr = []) => {
      const map = new Map();
      for (const item of currArr) {
        if (item && item.id) map.set(item.id, item);
      }
      for (const item of incArr) {
        if (!item || !item.id) continue;
        const existing = map.get(item.id);
        if (!existing || forceOverwrite) {
          map.set(item.id, item);
        } else {
          // 优先保留已结算状态或较新更新时间
          const existingSettled = existing.status === 'settled';
          const incomingSettled = item.status === 'settled';
          if (incomingSettled && !existingSettled) {
            map.set(item.id, item);
          } else {
            const t1 = Date.parse(existing.updatedAt || existing.settledAt || existing.createdAt || 0) || 0;
            const t2 = Date.parse(item.updatedAt || item.settledAt || item.createdAt || 0) || 0;
            if (t2 >= t1) map.set(item.id, { ...existing, ...item });
          }
        }
      }
      return Array.from(map.values()).sort((a, b) => {
        const ta = Date.parse(a.createdAt || 0) || 0;
        const tb = Date.parse(b.createdAt || 0) || 0;
        return tb - ta;
      });
    };

    return {
      walletBindings: combineList(currentState.walletBindings, incomingState.walletBindings),
      bets: combineList(currentState.bets, incomingState.bets),
      settlements: combineList(currentState.settlements, incomingState.settlements),
    };
  }

  function encodeBase64UrlUtf8(str) {
    const bytes = new TextEncoder().encode(str);
    let binary = '';
    for (let i = 0; i < bytes.length; i++) {
      binary += String.fromCharCode(bytes[i]);
    }
    const b64 = typeof global.btoa === 'function' ? global.btoa(binary) : '';
    return b64.replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
  }

  function decodeBase64UrlUtf8(b64url) {
    let b64 = b64url.replace(/-/g, '+').replace(/_/g, '/');
    while (b64.length % 4) b64 += '=';
    const binary = typeof global.atob === 'function' ? global.atob(b64) : '';
    const bytes = new Uint8Array(binary.length);
    for (let i = 0; i < binary.length; i++) {
      bytes[i] = binary.charCodeAt(i);
    }
    return new TextDecoder().decode(bytes);
  }

  // =========================================================================
  // 四、 Telegram 极速异步播报（事件驱动直推，无轮询等待）
  // =========================================================================
  function triggerTgBroadcastFast(eventData = {}) {
    const cfg = hooks.getAdminTgConfig() || {};
    const botToken = String(cfg.botToken || cfg.bot_token || '').trim();
    const chatId = String(cfg.chatId || cfg.chat_id || '').trim();

    if (!botToken || !chatId) {
      return false;
    }

    const text =
      typeof hooks.formatTgMessage === 'function'
        ? hooks.formatTgMessage(eventData)
        : defaultFormatTgMessage(eventData);

    tgSendQueue.push({
      botToken,
      chatId,
      text,
      retriesLeft: options.maxTgRetries,
    });

    flushTgQueueImmediately();
    return true;
  }

  function defaultFormatTgMessage(data) {
    const lines = [data.title || '🔔 系统实时播报'];
    if (data.address) lines.push(`• 钱包地址：${data.address}`);
    if (data.chain) lines.push(`• 网络：${data.chain}`);
    if (data.market) lines.push(`• 盘口/期号：${data.market}`);
    if (data.selection) lines.push(`• 投注选项：${data.selection}`);
    if (typeof data.amount === 'number') lines.push(`• 投注金额：${data.amount.toFixed(2)}`);
    if (typeof data.odds === 'number') lines.push(`• 赔率：${data.odds}`);
    if (data.status) lines.push(`• 状态：${data.status}`);
    if (typeof data.payout === 'number') lines.push(`• 派彩金额：${data.payout.toFixed(2)}`);
    if (data.drawResult) lines.push(`• 开奖结果：${data.drawResult}`);
    if (typeof data.balance === 'number') lines.push(`• 当前余额：${data.balance.toFixed(2)}`);
    if (data.userId) lines.push(`• 用户：${data.userId}`);
    lines.push(`• 时间：${new Date(data.time || Date.now()).toLocaleString()}`);
    return lines.join('\n');
  }

  async function flushTgQueueImmediately() {
    if (isFlushingTgQueue) return;
    isFlushingTgQueue = true;

    try {
      while (tgSendQueue.length > 0) {
        const now = Date.now();
        const elapsed = now - lastTgSentAt;
        if (elapsed < options.minTgIntervalMs) {
          await sleep(options.minTgIntervalMs - elapsed);
        }

        const task = tgSendQueue.shift();
        if (!task) continue;

        lastTgSentAt = Date.now();
        const ok = await sendTelegramMessageWithTimeout(
          task.botToken,
          task.chatId,
          task.text,
          options.tgTimeoutMs
        );

        if (!ok && task.retriesLeft > 0) {
          tgSendQueue.unshift({
            ...task,
            retriesLeft: task.retriesLeft - 1,
          });
          await sleep(250);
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
    const timer = controller ? setTimeout(() => controller.abort(), timeoutMs) : null;
    const endpoint = `https://api.telegram.org/bot${encodeURIComponent(botToken)}/sendMessage`;

    try {
      const fetchOpts = {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          chat_id: chatId,
          text: String(text).slice(0, 4096),
          disable_web_page_preview: true,
        }),
        keepalive: true,
      };
      if (controller) fetchOpts.signal = controller.signal;

      const resp = await fetch(endpoint, fetchOpts);
      if (!resp.ok) {
        const errBody = await resp.text().catch(() => '');
        console.warn('[TG Send Failed]', resp.status, errBody);
        return false;
      }
      return true;
    } catch (err) {
      console.warn('[TG Send Error]', err);
      return false;
    } finally {
      if (timer) clearTimeout(timer);
    }
  }

  function sleep(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }

  // 页面加载时自动检查 URL 中的跨设备同步码
  applyUrlSyncHashIfPresent();

  global.SmoothApp = {
    configure,
    getSnapshot,
    setBalance,
    // 钱包绑定
    submitWalletBindSmooth,
    isValidWalletAddress,
    // 投注与即时结算
    placeBetAndSettleFast,
    settleSingleBetNow,
    settleAllPendingNow,
    // 无 Supabase 跨设备同步
    exportCrossDeviceSyncCode,
    importCrossDeviceSyncCode,
    buildCrossDeviceSyncUrl,
    applyUrlSyncHashIfPresent,
    syncWithCustomEndpoint,
    // TG 播报
    triggerTgBroadcastFast,
  };
})(typeof window !== 'undefined' ? window : globalThis);
