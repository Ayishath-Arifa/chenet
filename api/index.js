import path from 'node:path';
import os from 'node:os';
import fs from 'node:fs';
import { createSchedulerEngine, normalizeUserId } from '../server/schedulerEngine.js';

const CLOUD_DATA_FILE = path.join(os.tmpdir(), 'chene-plant-care-cloud-store.json');

function getSupabaseConfig() {
  const url = (process.env.VITE_SUPABASE_URL || process.env.SUPABASE_URL || '').replace(/\/$/, '');
  const key = process.env.SUPABASE_SERVICE_ROLE_KEY || process.env.VITE_SUPABASE_ANON_KEY || '';
  return { url, key, enabled: Boolean(url && key) };
}

function supabaseHeaders(key, prefer) {
  const h = {
    apikey: key,
    Authorization: `Bearer ${key}`,
    'Content-Type': 'application/json'
  };
  if (prefer) h.Prefer = prefer;
  return h;
}

async function readJsonBody(req) {
  if (req.body !== undefined && req.body !== null) {
    if (typeof req.body === 'object') return req.body;
    if (typeof req.body === 'string') {
      try {
        return JSON.parse(req.body || '{}');
      } catch {
        return {};
      }
    }
  }
  return new Promise((resolve, reject) => {
    let body = '';
    req.on('data', (chunk) => {
      body += chunk;
      if (body.length > 5 * 1024 * 1024) reject(new Error('Payload too large'));
    });
    req.on('end', () => {
      try {
        resolve(JSON.parse(body || '{}'));
      } catch (err) {
        reject(err);
      }
    });
    req.on('error', reject);
  });
}

function sendJson(res, statusCode, payload) {
  res.setHeader('Content-Type', 'application/json');
  res.statusCode = statusCode;
  res.end(JSON.stringify(payload));
}

function loadCloudData() {
  try {
    if (fs.existsSync(CLOUD_DATA_FILE)) {
      return JSON.parse(fs.readFileSync(CLOUD_DATA_FILE, 'utf-8'));
    }
  } catch {
    // Ignore corrupt temp file
  }
  return {};
}

function saveCloudData(data) {
  try {
    fs.writeFileSync(CLOUD_DATA_FILE, JSON.stringify(data, null, 2), 'utf-8');
  } catch {
    // Non-fatal on ephemeral fs
  }
}

// Column whitelists matching supabase-schema.sql so PostgREST never rejects extra fields
function pick(obj, keys) {
  const out = {};
  for (const k of keys) {
    if (obj[k] !== undefined) out[k] = obj[k];
  }
  return out;
}

const PREF_COLS = [
  'id', 'user_id', 'notifications_enabled', 'watering_enabled', 'fertilizer_enabled',
  'maintenance_enabled', 'browser_push_enabled', 'email_enabled', 'auto_daily_emails_enabled',
  'email_address', 'preferred_time', 'reminder_frequency_mode', 'overdue_reminders_enabled',
  'waking_hours', 'quiet_hours', 'timezone', 'updated_at'
];

const EMAIL_REM_COLS = [
  'id', 'user_id', 'recipient_email', 'kind', 'slot_label', 'cycle_date_key',
  'plant_id', 'plant_name', 'care_type', 'custom_label', 'time_input',
  'normalized_time', 'display_time', 'timezone', 'local_date_key', 'scheduled_at',
  'status', 'attempts', 'max_attempts', 'next_retry_at', 'last_error', 'sent_at',
  'dedupe_key', 'created_at', 'updated_at'
];

const SCHED_COLS = [
  'id', 'user_id', 'plant_id', 'plant_name', 'care_type', 'custom_label',
  'frequency', 'preferred_time', 'next_reminder_at', 'last_completed_at',
  'is_active', 'updated_at'
];

async function safeSupabaseFetch(pathAndQuery, options = {}) {
  const sb = getSupabaseConfig();
  if (!sb.enabled) return null;
  try {
    const res = await fetch(`${sb.url}/rest/v1/${pathAndQuery}`, {
      ...options,
      headers: {
        ...supabaseHeaders(sb.key, options.prefer),
        ...(options.headers || {})
      }
    });
    return res;
  } catch {
    return null;
  }
}

async function hydrateEngineFromSupabase(engine, userId = null) {
  const sb = getSupabaseConfig();
  if (!sb.enabled) return;

  const userFilter = userId ? `user_id=eq.${encodeURIComponent(userId)}&` : '';
  const [schedRes, prefRes, notifRes, emailRemRes] = await Promise.all([
    safeSupabaseFetch(`reminder_schedules?${userFilter}select=*`),
    safeSupabaseFetch(`notification_preferences?${userFilter}select=*`),
    safeSupabaseFetch(`notifications?${userFilter}order=created_at.desc&limit=500`),
    safeSupabaseFetch(`email_reminders?${userFilter}select=*`)
  ]);

  const state = engine._getState();
  if (schedRes?.ok) {
    const rows = await schedRes.json();
    if (Array.isArray(rows) && rows.length) {
      const byId = new Map(state.reminderSchedules.map((r) => [r.id, r]));
      for (const row of rows) byId.set(row.id, { ...byId.get(row.id), ...row });
      state.reminderSchedules = Array.from(byId.values());
    }
  }
  if (prefRes?.ok) {
    const rows = await prefRes.json();
    if (Array.isArray(rows)) {
      for (const row of rows) {
        if (row?.user_id) state.preferencesByUser[row.user_id] = row;
      }
    }
  }
  if (notifRes?.ok) {
    const rows = await notifRes.json();
    if (Array.isArray(rows) && rows.length) {
      const byId = new Map(state.notifications.map((r) => [r.id, r]));
      for (const row of rows) byId.set(row.id, row);
      state.notifications = Array.from(byId.values());
    }
  }
  if (emailRemRes?.ok) {
    const rows = await emailRemRes.json();
    if (Array.isArray(rows) && rows.length) {
      const byId = new Map(state.emailReminders.map((r) => [r.id, r]));
      for (const row of rows) byId.set(row.id, row);
      state.emailReminders = Array.from(byId.values());
    }
  }
}

async function upsertRows(table, rows, cols = null) {
  if (!Array.isArray(rows) || rows.length === 0) return;
  const cleaned = cols ? rows.map((r) => pick(r, cols)) : rows;
  await safeSupabaseFetch(table, {
    method: 'POST',
    prefer: 'resolution=merge-duplicates,return=minimal',
    body: JSON.stringify(cleaned)
  });
}

function createEngine() {
  const sb = getSupabaseConfig();
  return createSchedulerEngine({
    supabaseUrl: sb.url,
    supabaseAnonKey: sb.key,
    resendApiKey: process.env.RESEND_API_KEY || '',
    gmailUser: process.env.GMAIL_USER || '',
    gmailAppPassword: process.env.GMAIL_APP_PASSWORD || '',
    smtpHost: process.env.SMTP_HOST || '',
    smtpPort: process.env.SMTP_PORT || '',
    smtpUser: process.env.SMTP_USER || '',
    smtpPass: process.env.SMTP_PASS || '',
    smtpFrom: process.env.SMTP_FROM || '',
    webhookUrl: process.env.NOTIFICATION_WEBHOOK_URL || '',
    appUrl: process.env.APP_URL || (process.env.VERCEL_URL ? `https://${process.env.VERCEL_URL}` : 'https://chenet.vercel.app')
  });
}

function resolvePathname(req, urlObj) {
  const rewrittenPath = urlObj.searchParams.get('__path');
  if (rewrittenPath) {
    return `/api/${rewrittenPath.replace(/^\/+/, '')}`;
  }
  return urlObj.pathname;
}

export default async function handler(req, res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, PUT, PATCH, DELETE, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization, X-User-Id');

  if (req.method === 'OPTIONS') {
    res.statusCode = 204;
    res.end();
    return;
  }

  const host = req.headers.host || 'chenet.vercel.app';
  const urlObj = new URL(req.url || '/api', `https://${host}`);
  const pathname = resolvePathname(req, urlObj);
  const queryUserId = urlObj.searchParams.get('userId') || req.headers['x-user-id'] || '';

  const scheduler = createEngine();
  const cloudStoresByUser = loadCloudData();

  try {
    // SSE stream (serverless functions cannot hold open infinite streams; respond cleanly)
    if (pathname === '/api/sync/events' && req.method === 'GET') {
      res.writeHead(200, {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache',
        Connection: 'close',
        'Access-Control-Allow-Origin': '*'
      });
      res.write(`data: ${JSON.stringify({ type: 'connected', serverless: true, updatedAt: new Date().toISOString() })}\n\n`);
      res.end();
      return;
    }

    // GET /api/sync
    if (pathname === '/api/sync' && req.method === 'GET') {
      const reqUserId = normalizeUserId(queryUserId || 'guest');
      const userStore = cloudStoresByUser[reqUserId] || null;
      return sendJson(res, 200, {
        success: true,
        data: userStore,
        updatedAt: userStore?.updatedAt || new Date().toISOString()
      });
    }

    // POST /api/sync
    if (pathname === '/api/sync' && req.method === 'POST') {
      const payload = await readJsonBody(req);
      const reqUserId = normalizeUserId(payload.userId || payload.user?.email || payload.user?.id || 'guest');
      await hydrateEngineFromSupabase(scheduler, reqUserId);

      cloudStoresByUser[reqUserId] = {
        ...(cloudStoresByUser[reqUserId] || {}),
        ...(payload.plants !== undefined && { plants: payload.plants }),
        ...(payload.activityLogs !== undefined && { activityLogs: payload.activityLogs }),
        ...(payload.settings !== undefined && { settings: payload.settings }),
        ...(payload.user !== undefined && { user: payload.user }),
        updatedAt: new Date().toISOString()
      };
      saveCloudData(cloudStoresByUser);

      const loginEmail = payload.user?.email || (reqUserId.includes('@') ? reqUserId : '');
      if (loginEmail) {
        const prefs = scheduler.bindLoginEmail(reqUserId, loginEmail, payload.timezone || 'Asia/Kolkata');
        await upsertRows('notification_preferences', [prefs], PREF_COLS);
      }
      if (Array.isArray(payload.plants)) {
        const syncRes = scheduler.syncPlantSchedules(reqUserId, payload.plants, {
          isWinterMode: Boolean(payload.settings?.winterMode)
        });
        await upsertRows('reminder_schedules', syncRes.schedules || [], SCHED_COLS);
      }

      return sendJson(res, 200, { success: true, updatedAt: cloudStoresByUser[reqUserId].updatedAt });
    }

    // POST /api/auth/google
    if (pathname === '/api/auth/google' && req.method === 'POST') {
      const data = await readJsonBody(req);
      const userProfile = {
        id: data.id || `google-user-${Date.now()}`,
        name: data.name || 'Google User',
        email: data.email || 'user@gmail.com',
        picture: data.picture || '/default-avatar.jpg',
        authProvider: 'google',
        verified: true,
        role: 'Collection Curator',
        lastLogin: new Date().toISOString()
      };
      const reqUserId = normalizeUserId(userProfile.email || userProfile.id);
      if (userProfile.email) {
        await hydrateEngineFromSupabase(scheduler, reqUserId);
        const prefs = scheduler.bindLoginEmail(reqUserId, userProfile.email);
        await upsertRows('notification_preferences', [prefs], PREF_COLS);
      }
      cloudStoresByUser[reqUserId] = {
        ...(cloudStoresByUser[reqUserId] || {}),
        user: userProfile,
        updatedAt: new Date().toISOString()
      };
      saveCloudData(cloudStoresByUser);
      return sendJson(res, 200, { success: true, user: userProfile });
    }

    // GET / PUT /api/preferences
    if (pathname === '/api/preferences' && req.method === 'GET') {
      const userId = normalizeUserId(queryUserId || 'guest');
      const tz = urlObj.searchParams.get('timezone') || 'Asia/Kolkata';
      const loginEmail = urlObj.searchParams.get('email') || '';
      await hydrateEngineFromSupabase(scheduler, userId);
      if (loginEmail || userId.includes('@')) {
        const prefs = scheduler.bindLoginEmail(userId, loginEmail, tz);
        await upsertRows('notification_preferences', [prefs], PREF_COLS);
      }
      return sendJson(res, 200, {
        success: true,
        preferences: scheduler.getPreferences(userId, tz),
        emailStatus: scheduler.getEmailStatus(userId)
      });
    }

    if (pathname === '/api/preferences' && req.method === 'PUT') {
      const payload = await readJsonBody(req);
      const userId = normalizeUserId(payload.userId || queryUserId || 'guest');
      await hydrateEngineFromSupabase(scheduler, userId);
      const result = scheduler.updatePreferences(userId, payload.preferences || payload);
      if (result.error) return sendJson(res, result.status, { success: false, error: result.error });
      await upsertRows('notification_preferences', [result.preferences], PREF_COLS);
      return sendJson(res, 200, { success: true, preferences: result.preferences });
    }

    // GET / DELETE /api/notifications
    if (pathname === '/api/notifications' && req.method === 'GET') {
      const userId = normalizeUserId(queryUserId || 'guest');
      await hydrateEngineFromSupabase(scheduler, userId);
      return sendJson(res, 200, { success: true, ...scheduler.getNotifications(userId) });
    }

    if (pathname === '/api/notifications' && req.method === 'DELETE') {
      const userId = normalizeUserId(queryUserId || 'guest');
      await hydrateEngineFromSupabase(scheduler, userId);
      const result = scheduler.clearNotifications(userId);
      await safeSupabaseFetch(`notifications?user_id=eq.${encodeURIComponent(userId)}`, { method: 'DELETE' });
      return sendJson(res, 200, { success: true, ...result });
    }

    // POST /api/notifications/sync-schedules
    if (pathname === '/api/notifications/sync-schedules' && req.method === 'POST') {
      const payload = await readJsonBody(req);
      const userId = normalizeUserId(payload.userId || queryUserId || 'guest');
      await hydrateEngineFromSupabase(scheduler, userId);
      if (payload.userEmail || userId.includes('@')) {
        const prefs = scheduler.bindLoginEmail(userId, payload.userEmail || '', payload.timezone || 'Asia/Kolkata');
        await upsertRows('notification_preferences', [prefs], PREF_COLS);
      }
      const result = scheduler.syncPlantSchedules(userId, payload.plants, {
        isWinterMode: Boolean(payload.isWinterMode),
        timezone: payload.timezone
      });
      if (result.error) return sendJson(res, result.status, { success: false, error: result.error });
      await Promise.all([
        upsertRows('reminder_schedules', result.schedules || [], SCHED_COLS),
        upsertRows('notifications', result.generatedNotifications || [])
      ]);
      return sendJson(res, 200, { success: true, ...result, emailStatus: scheduler.getEmailStatus(userId) });
    }

    // POST /api/notifications/mark-all-read
    if (pathname === '/api/notifications/mark-all-read' && req.method === 'POST') {
      const payload = await readJsonBody(req);
      const userId = normalizeUserId(payload.userId || queryUserId || 'guest');
      await hydrateEngineFromSupabase(scheduler, userId);
      const result = scheduler.markAllRead(userId);
      await safeSupabaseFetch(`notifications?user_id=eq.${encodeURIComponent(userId)}`, {
        method: 'PATCH',
        body: JSON.stringify({ is_read: true })
      });
      return sendJson(res, 200, { success: true, ...result });
    }

    // POST /api/notifications/complete-care
    if (pathname === '/api/notifications/complete-care' && req.method === 'POST') {
      const payload = await readJsonBody(req);
      const userId = normalizeUserId(payload.userId || queryUserId || 'guest');
      if (!payload.plantId || !payload.careType) {
        return sendJson(res, 400, { success: false, error: 'plantId and careType are required.' });
      }
      await hydrateEngineFromSupabase(scheduler, userId);
      const result = scheduler.completeCareAction(userId, payload);
      await Promise.all([
        upsertRows('reminder_schedules', scheduler.getSchedules(userId), SCHED_COLS),
        upsertRows('email_reminders', scheduler.getEmailReminders(userId).reminders, EMAIL_REM_COLS)
      ]);
      return sendJson(res, 200, { success: true, ...result });
    }

    // POST /api/notifications/test-email
    if (pathname === '/api/notifications/test-email' && req.method === 'POST') {
      const payload = await readJsonBody(req);
      const userId = normalizeUserId(payload.userId || queryUserId || 'guest');
      await hydrateEngineFromSupabase(scheduler, userId);
      const prefs = scheduler.getPreferences(userId);
      const targetEmail = payload.email || prefs.email_address;
      const dispatchResult = await scheduler.dispatchEmailReminder(
        { ...prefs, email_enabled: true, email_address: targetEmail },
        {
          title: 'Chène Botanical — Test Email Reminder',
          message: 'Your plant care email reminder channel is connected and working on Vercel.',
          plant_name: 'Chène Conservatory',
          status: 'due',
          scheduled_at: new Date().toISOString()
        }
      );
      return sendJson(res, 200, {
        success: dispatchResult.sent,
        configured: dispatchResult.configured,
        provider: dispatchResult.provider,
        to: dispatchResult.to,
        emailStatus: scheduler.getEmailStatus(userId),
        message: dispatchResult.sent
          ? `Test email dispatched via ${dispatchResult.provider} to ${dispatchResult.to}!`
          : !dispatchResult.configured
            ? 'Email server credentials missing on Vercel. Add GMAIL_USER & GMAIL_APP_PASSWORD in Vercel Environment Variables and redeploy.'
            : dispatchResult.reason || 'Email delivery failed.'
      });
    }

    // POST /api/notifications/send-pending-email
    if (pathname === '/api/notifications/send-pending-email' && req.method === 'POST') {
      const payload = await readJsonBody(req);
      const userId = normalizeUserId(payload.userId || queryUserId || 'guest');
      await hydrateEngineFromSupabase(scheduler, userId);
      const result = await scheduler.sendPendingSummaryToEmail(userId, payload.email || null);
      return sendJson(res, 200, {
        success: result.sent,
        ...result,
        emailStatus: scheduler.getEmailStatus(userId),
        message: result.sent
          ? `Sent ${result.pendingCount} pending task${result.pendingCount === 1 ? '' : 's'} to ${result.to} via ${result.provider}.`
          : result.pendingCount === 0
            ? 'All plant care tasks are currently up to date — no pending reminders to email.'
            : !result.configured
              ? `Found ${result.pendingCount} pending task(s), but no email transport is configured in Vercel Environment Variables.`
              : result.reason || 'Failed to send pending email.'
      });
    }

    // PATCH / DELETE /api/notifications/:id
    if (pathname.startsWith('/api/notifications/') && pathname.split('/').length === 4) {
      const notifId = decodeURIComponent(pathname.split('/')[3]);
      if (req.method === 'PATCH') {
        const payload = await readJsonBody(req);
        const userId = normalizeUserId(payload.userId || queryUserId || 'guest');
        await hydrateEngineFromSupabase(scheduler, userId);
        const result = scheduler.updateNotification(userId, notifId, payload);
        if (result.error) return sendJson(res, result.status, { success: false, error: result.error });
        await upsertRows('notifications', [result.notification]);
        return sendJson(res, 200, { success: true, notification: result.notification });
      }
      if (req.method === 'DELETE') {
        const userId = normalizeUserId(queryUserId || 'guest');
        await hydrateEngineFromSupabase(scheduler, userId);
        const result = scheduler.deleteNotification(userId, notifId);
        if (result.error) return sendJson(res, result.status, { success: false, error: result.error });
        await safeSupabaseFetch(
          `notifications?id=eq.${encodeURIComponent(notifId)}&user_id=eq.${encodeURIComponent(userId)}`,
          { method: 'DELETE' }
        );
        return sendJson(res, 200, { success: true, deletedId: result.deletedId });
      }
    }

    // GET /api/schedules & POST /api/schedules/custom
    if (pathname === '/api/schedules' && req.method === 'GET') {
      const userId = normalizeUserId(queryUserId || 'guest');
      await hydrateEngineFromSupabase(scheduler, userId);
      return sendJson(res, 200, { success: true, schedules: scheduler.getSchedules(userId) });
    }

    if (pathname === '/api/schedules/custom' && req.method === 'POST') {
      const payload = await readJsonBody(req);
      const userId = normalizeUserId(payload.userId || queryUserId || 'guest');
      await hydrateEngineFromSupabase(scheduler, userId);
      const result = scheduler.createCustomReminder(userId, payload);
      if (result.error) return sendJson(res, result.status, { success: false, error: result.error });
      await Promise.all([
        upsertRows('reminder_schedules', [result.schedule], SCHED_COLS),
        upsertRows('notifications', result.generatedNotifications || [])
      ]);
      return sendJson(res, 201, { success: true, ...result });
    }

    // PATCH / DELETE /api/schedules/:id
    if (pathname.startsWith('/api/schedules/') && pathname.split('/').length === 4) {
      const scheduleId = decodeURIComponent(pathname.split('/')[3]);
      if (req.method === 'PATCH') {
        const payload = await readJsonBody(req);
        const userId = normalizeUserId(payload.userId || queryUserId || 'guest');
        await hydrateEngineFromSupabase(scheduler, userId);
        const result = scheduler.toggleScheduleActive(userId, scheduleId, payload.is_active);
        if (result.error) return sendJson(res, result.status, { success: false, error: result.error });
        await upsertRows('reminder_schedules', [result.schedule], SCHED_COLS);
        return sendJson(res, 200, { success: true, schedule: result.schedule });
      }
      if (req.method === 'DELETE') {
        const userId = normalizeUserId(queryUserId || 'guest');
        await hydrateEngineFromSupabase(scheduler, userId);
        const result = scheduler.deleteSchedule(userId, scheduleId);
        if (result.error) return sendJson(res, result.status, { success: false, error: result.error });
        await safeSupabaseFetch(
          `reminder_schedules?id=eq.${encodeURIComponent(scheduleId)}&user_id=eq.${encodeURIComponent(userId)}`,
          { method: 'DELETE' }
        );
        return sendJson(res, 200, { success: true, deletedId: result.deletedId });
      }
    }

    // GET / POST /api/email-reminders
    if (pathname === '/api/email-reminders' && req.method === 'GET') {
      const userId = normalizeUserId(queryUserId || 'guest');
      const loginEmail = urlObj.searchParams.get('email') || '';
      const tz = urlObj.searchParams.get('timezone') || 'Asia/Kolkata';
      await hydrateEngineFromSupabase(scheduler, userId);
      if (loginEmail || userId.includes('@')) {
        const prefs = scheduler.bindLoginEmail(userId, loginEmail, tz);
        await upsertRows('notification_preferences', [prefs], PREF_COLS);
      }
      const createdDaily = scheduler.ensureDailyRandomEmailJobs(userId);
      if (createdDaily.length > 0) {
        await upsertRows('email_reminders', createdDaily, EMAIL_REM_COLS);
      }
      return sendJson(res, 200, { success: true, ...scheduler.getEmailReminders(userId) });
    }

    if (pathname === '/api/email-reminders' && req.method === 'POST') {
      const payload = await readJsonBody(req);
      const userId = normalizeUserId(payload.userId || queryUserId || 'guest');
      await hydrateEngineFromSupabase(scheduler, userId);
      const result = scheduler.createCustomEmailReminder(userId, payload);
      if (result.error) return sendJson(res, result.status, { success: false, error: result.error });
      await upsertRows('email_reminders', [result.reminder], EMAIL_REM_COLS);
      return sendJson(res, 201, {
        success: true,
        reminder: result.reminder,
        ...scheduler.getEmailReminders(userId)
      });
    }

    // PATCH / DELETE /api/email-reminders/:id
    if (pathname.startsWith('/api/email-reminders/') && pathname.split('/').length === 4) {
      const reminderId = decodeURIComponent(pathname.split('/')[3]);
      if (req.method === 'PATCH') {
        const payload = await readJsonBody(req);
        const userId = normalizeUserId(payload.userId || queryUserId || 'guest');
        await hydrateEngineFromSupabase(scheduler, userId);
        const result =
          payload.action === 'cancel'
            ? scheduler.cancelEmailReminder(userId, reminderId, payload.reason)
            : scheduler.updateCustomEmailReminder(userId, reminderId, payload);
        if (result.error) return sendJson(res, result.status, { success: false, error: result.error });
        await upsertRows('email_reminders', [result.reminder], EMAIL_REM_COLS);
        return sendJson(res, 200, {
          success: true,
          reminder: result.reminder,
          ...scheduler.getEmailReminders(userId)
        });
      }
      if (req.method === 'DELETE') {
        const userId = normalizeUserId(queryUserId || 'guest');
        await hydrateEngineFromSupabase(scheduler, userId);
        const result = scheduler.deleteEmailReminder(userId, reminderId);
        if (result.error) return sendJson(res, result.status, { success: false, error: result.error });
        await safeSupabaseFetch(
          `email_reminders?id=eq.${encodeURIComponent(reminderId)}&user_id=eq.${encodeURIComponent(userId)}`,
          { method: 'DELETE' }
        );
        return sendJson(res, 200, {
          success: true,
          deletedId: result.deletedId,
          ...scheduler.getEmailReminders(userId)
        });
      }
    }

    // GET / POST /api/scheduler/run or /api/cron/run-reminders
    if (
      (pathname === '/api/scheduler/run' || pathname === '/api/cron/run-reminders') &&
      (req.method === 'POST' || req.method === 'GET')
    ) {
      const payload = req.method === 'POST' ? await readJsonBody(req) : {};
      const targetUser = payload.userId || urlObj.searchParams.get('userId') || null;
      await hydrateEngineFromSupabase(scheduler, targetUser);
      const result = scheduler.runDueScheduler({
        targetUserId: targetUser || null,
        bypassQuietHours: Boolean(payload.bypassQuietHours)
      });
      const emailResult = await scheduler.processEmailReminders({
        targetUserId: targetUser || null
      });
      const state = scheduler._getState();
      await Promise.all([
        upsertRows('notifications', result.created || []),
        upsertRows('email_reminders', state.emailReminders || [], EMAIL_REM_COLS)
      ]);
      return sendJson(res, 200, { success: true, ...result, emailResult });
    }

    return sendJson(res, 404, { success: false, error: `Unknown API endpoint: ${pathname}` });
  } catch (err) {
    return sendJson(res, 400, { success: false, error: err?.message || 'API error' });
  }
}
