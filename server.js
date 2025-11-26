// Tesla Powerwall Controller - Sanitized for Public Repository
// See .env.example for required environment variables

const express = require('express');
const cors = require('cors');
const fetch = require('node-fetch');
const cron = require('node-cron');
const crypto = require('crypto');
const app = express();
const PORT = process.env.PORT || 3000;
const path = require('path');
const sqlite3 = require('sqlite3').verbose();
const KustoSync = require('./kusto-sync');

const SCHEDULES_DB = process.env.RAILWAY_VOLUME_MOUNT_PATH 
  ? `${process.env.RAILWAY_VOLUME_MOUNT_PATH}/schedules.db`
  : '/app/data/schedules.db';

let db;
let kustoSync;
let activeSessions = new Map();

// Configuration from environment variables
const CONFIG = {
  energySiteId: parseInt(process.env.TESLA_SITE_ID) || null,
  appDomain: process.env.APP_DOMAIN || 'localhost:3000',
  homeLat: parseFloat(process.env.HOME_LAT) || 51.5074,
  homeLon: parseFloat(process.env.HOME_LON) || -0.1278,
  siteName: process.env.SITE_NAME || 'My Powerwall',
  adminUsername: process.env.ADMIN_USERNAME || 'admin',
  adminPasswordHash: process.env.ADMIN_PASSWORD_HASH,
  adminSalt: process.env.ADMIN_SALT || crypto.randomBytes(16).toString('hex'),
  longSessionUsername: process.env.LONG_SESSION_USERNAME // Optional: username that gets 90-day sessions
};

let appData = {
  accessToken: null,
  refreshToken: null,
  energySiteId: CONFIG.energySiteId,
  siteName: CONFIG.siteName,
  schedules: new Map(),
  lastTokenRefresh: null,
  partnerToken: null,
  registeredDomains: new Set(),
  clientId: null,
  clientSecret: null,
  powerwallData: null,
  lastDataUpdate: null,
  powerSchedules: new Map(),
  scheduleJobs: new Map()
};

function initializeDatabase() {
  return new Promise((resolve, reject) => {
    db = new sqlite3.Database(SCHEDULES_DB, (err) => {
      if (err) {
        console.error('Error opening database:', err);
        return reject(err);
      }
      console.log('Connected to SQLite database');
      console.log('Database path:', SCHEDULES_DB);
      console.log('Using persistent volume:', !!process.env.RAILWAY_VOLUME_MOUNT_PATH);
      
      // Create schedules table
      db.run(`
        CREATE TABLE IF NOT EXISTS schedules (
          id TEXT PRIMARY KEY,
          name TEXT NOT NULL,
          chargeTime TEXT NOT NULL,
          chargeReserve INTEGER NOT NULL,
          dischargeTime TEXT NOT NULL,
          dischargeReserve INTEGER NOT NULL,
          autoAdjust BOOLEAN DEFAULT 0,
          timezone TEXT DEFAULT 'Europe/London',
          isActive BOOLEAN DEFAULT 1,
          userId TEXT NOT NULL,
          createdAt DATETIME DEFAULT CURRENT_TIMESTAMP,
          lastRun DATETIME, 
          nextRun DATETIME
        )
      `, (err) => {
        if (err) {
          console.error('Error creating table:', err);
          return reject(err);
        }
        console.log('Table ready: Schedules');
      });

      // Create tokens table for persistent token storage
      db.run(`
        CREATE TABLE IF NOT EXISTS tokens (
          id INTEGER PRIMARY KEY,
          accessToken TEXT,
          refreshToken TEXT,
          lastTokenRefresh TEXT,
          clientId TEXT,
          clientSecret TEXT,
          energySiteId INTEGER,
          partnerToken TEXT,
          createdAt DATETIME DEFAULT CURRENT_TIMESTAMP,
          updatedAt DATETIME DEFAULT CURRENT_TIMESTAMP
        )
      `, (err) => {
        if (err) {
          console.error('Error creating tokens table:', err);
          return reject(err);
        }
        console.log('Table ready: Tokens');
        resolve();
      });

      // Create daily history table
      db.run(`
        CREATE TABLE IF NOT EXISTS daily_energy_history (
          date DATE PRIMARY KEY,
          peak_home_load REAL,
          total_home_usage REAL,
          peak_solar_generation REAL,
          total_solar_generation REAL,
          peak_grid_import REAL,
          total_grid_import REAL,
          total_grid_export REAL,
          battery_charged REAL,
          battery_discharged REAL,
          weather_temp_high REAL,
          weather_temp_low REAL,
          weather_condition TEXT,
          cloud_cover INTEGER,
          precipitation REAL,
          day_of_week INTEGER,
          created_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
      `, (err) => {
        if (err) {
          console.error('Error creating daily_energy_history table:', err);
          return reject(err);
        }
        console.log('Table ready: Daily energy history');

        // Add solar breakdown columns if they don't exist
        db.run(`ALTER TABLE daily_energy_history ADD COLUMN solar_to_home REAL`, (err) => {
          if (err && !err.message.includes('duplicate column')) console.error('Error adding solar_to_home:', err);
        });
        db.run(`ALTER TABLE daily_energy_history ADD COLUMN solar_to_battery REAL`, (err) => {
          if (err && !err.message.includes('duplicate column')) console.error('Error adding solar_to_battery:', err);
        });
        db.run(`ALTER TABLE daily_energy_history ADD COLUMN solar_to_grid REAL`, (err) => {
          if (err && !err.message.includes('duplicate column')) console.error('Error adding solar_to_grid:', err);
        });

        // Add forecast columns if they don't exist
        db.run(`ALTER TABLE daily_energy_history ADD COLUMN forecast_temp_high REAL`, (err) => {
          if (err && !err.message.includes('duplicate column')) console.error('Error adding forecast_temp_high:', err);
        });
        db.run(`ALTER TABLE daily_energy_history ADD COLUMN forecast_temp_low REAL`, (err) => {
          if (err && !err.message.includes('duplicate column')) console.error('Error adding forecast_temp_low:', err);
        });
        db.run(`ALTER TABLE daily_energy_history ADD COLUMN forecast_condition TEXT`, (err) => {
          if (err && !err.message.includes('duplicate column')) console.error('Error adding forecast_condition:', err);
        });
        db.run(`ALTER TABLE daily_energy_history ADD COLUMN forecast_cloud_cover INTEGER`, (err) => {
          if (err && !err.message.includes('duplicate column')) console.error('Error adding forecast_cloud_cover:', err);
        });
        db.run(`ALTER TABLE daily_energy_history ADD COLUMN forecast_precipitation REAL`, (err) => {
          if (err && !err.message.includes('duplicate column')) console.error('Error adding forecast_precipitation:', err);
        });

        resolve();
      });

      // Google Assistant Users table
      db.run(`
        CREATE TABLE IF NOT EXISTS google_users (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          email TEXT UNIQUE NOT NULL,
          created_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
      `, (err) => {
        if (err) {
          console.error('Error creating google_users table:', err);
        } else {
          console.log('Table ready: Google users');
        }
      });

      // Google Assistant OAuth Tokens table
      db.run(`
        CREATE TABLE IF NOT EXISTS google_tokens (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          user_id INTEGER NOT NULL,
          access_token TEXT NOT NULL,
          refresh_token TEXT,
          token_type TEXT DEFAULT 'Bearer',
          expires_at DATETIME NOT NULL,
          created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
          updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
          FOREIGN KEY (user_id) REFERENCES google_users(id)
        )
      `, (err) => {
        if (err) {
          console.error('Error creating google_tokens table:', err);
        } else {
          console.log('Table ready: Google tokens');
        }
      });

      // Google Assistant Command History table
      db.run(`
        CREATE TABLE IF NOT EXISTS assistant_commands (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          user_id INTEGER NOT NULL,
          command TEXT NOT NULL,
          response TEXT,
          success BOOLEAN DEFAULT 1,
          created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
          FOREIGN KEY (user_id) REFERENCES google_users(id)
        )
      `, (err) => {
        if (err) {
          console.error('Error creating assistant_commands table:', err);
        } else {
          console.log('Table ready: Assistant commands');
        }
      });

      // Initialize Kusto after database is ready
      if (process.env.KUSTO_CLUSTER_URL) {
        kustoSync = new KustoSync({
          clusterUrl: process.env.KUSTO_CLUSTER_URL,
          database: process.env.KUSTO_DATABASE,
          table: process.env.KUSTO_TABLE,
          clientId: process.env.KUSTO_CLIENT_ID,
          clientSecret: process.env.KUSTO_CLIENT_SECRET,
          tenantId: process.env.KUSTO_TENANT_ID
        }, db);
        
        console.log('✅ Kusto sync initialized');
      }

      // Create indexes
      db.run('CREATE INDEX IF NOT EXISTS idx_google_tokens_user ON google_tokens(user_id)');
      db.run('CREATE INDEX IF NOT EXISTS idx_google_tokens_expires ON google_tokens(expires_at)');

      // Table for users
      db.run(`
        CREATE TABLE IF NOT EXISTS users (
          username TEXT PRIMARY KEY,
          passwordHash TEXT NOT NULL,
          salt TEXT NOT NULL,
          email TEXT,
          role TEXT DEFAULT 'user',
          created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
          last_login DATETIME,
          is_active BOOLEAN DEFAULT 1
        )
      `, (err) => {
        if (err) {
          console.error('Error creating users table:', err);
          return reject(err);
        }
        console.log('Users table ready');
        
        // Create initial admin user from environment variables if provided
        if (process.env.ADMIN_PASSWORD) {
          const salt = crypto.randomBytes(16).toString('hex');
          const passwordHash = hashPassword(process.env.ADMIN_PASSWORD, salt);
          
          db.run(`
            INSERT OR IGNORE INTO users (username, passwordHash, salt, role)
            VALUES (?, ?, ?, ?)
          `, [CONFIG.adminUsername, passwordHash, salt, 'admin'], (err) => {
            if (err) {
              console.error('Error creating admin user:', err);
            } else {
              console.log('Admin user ready');
            }
          });
        }
        
        resolve();
      });
    });
  });
}

// Initialize database and load both schedules and tokens
initializeDatabase().then(() => {
  return loadTokensFromDatabase();
}).then(() => {
  return new Promise((resolve, reject) => {
    db.all('SELECT * FROM schedules WHERE isActive = 1', (err, rows) => {
      if (err) {
        console.error('Error loading schedules:', err);
        return reject(err);
      }
      
      console.log(`Loaded ${rows.length} active schedules from database`);
      
      rows.forEach(row => {
        const schedule = {
          id: row.id,
          name: row.name,
          chargeTime: row.chargeTime,
          chargeReserve: row.chargeReserve,
          dischargeTime: row.dischargeTime,
          dischargeReserve: row.dischargeReserve,
          autoAdjust: Boolean(row.autoAdjust),
          userId: row.userId,
          timezone: row.timezone || 'Europe/London',
          isActive: Boolean(row.isActive),
          createdAt: new Date(row.createdAt),
          lastRun: row.lastRun ? new Date(row.lastRun) : null,
          nextRun: row.nextRun ? new Date(row.nextRun) : null
        };
        
        console.log(`Re-registering cron job for schedule: ${schedule.name}`);
        scheduleJob(schedule);
      });
      
      console.log(`Re-registered ${rows.length} cron jobs`);
      resolve(rows);
    });
  });
}).catch(console.error);

// Ensure Admin exists
function ensureAdminUser() {
  db.run(`UPDATE users SET role = 'admin' WHERE username = ?`, [CONFIG.adminUsername], (err) => {
    if (err) {
      console.error('Error setting admin role:', err);
    } else {
      console.log('✅ Admin role confirmed for user:', CONFIG.adminUsername);
    }
  });
}

// Dashboard data endpoint
app.get('/api/dashboard-data', requireAuth, async (req, res) => {
  console.log('🔍 dashboard-data endpoint called at:', new Date().toISOString());
  
  try {
    const liveStatus = await teslaApiCall(`energy_sites/${appData.energySiteId}/live_status`);
    const siteInfo = await teslaApiCall(`energy_sites/${appData.energySiteId}/site_info`);
    const siteStatus = await teslaApiCall(`energy_sites/${appData.energySiteId}/site_status`);
    
    const lastHistoryDate = await new Promise((resolve) => {
      db.get('SELECT date FROM daily_energy_history ORDER BY created_at DESC LIMIT 1', (err, row) => {
        if (err || !row) {
          resolve(null);
        } else {
          resolve(row.date);
        }
      });
    });

    // Serve service worker
    app.get('/service-worker.js', (req, res) => {
      res.setHeader('Content-Type', 'application/javascript');
      res.setHeader('Cache-Control', 'no-cache');
      res.send(`
        // Service Worker for Tesla Powerwall Controller PWA
        const CACHE_NAME = 'powerwall-v1';

        self.addEventListener('install', (event) => {
          console.log('Service Worker installing.');
          self.skipWaiting();
        });

        self.addEventListener('activate', (event) => {
          console.log('Service Worker activating.');
          return self.clients.claim();
        });

        self.addEventListener('fetch', (event) => {
          event.respondWith(fetch(event.request));
        });
      `);
    });
    
    const now = new Date();
    const startOfDay = new Date(now.getFullYear(), now.getMonth(), now.getDate());
    const startDate = startOfDay.toISOString().split('.')[0] + 'Z';
    const endDate = now.toISOString().split('.')[0] + 'Z';
    
    const calendarData = await teslaApiCall(
      `energy_sites/${appData.energySiteId}/calendar_history?kind=energy&start_date=${startDate}&end_date=${endDate}&period=day&time_zone=Europe/London`
    );
    
    const live = liveStatus.response;
    const site = siteInfo.response;
    
    const solarPowerKw = (live.solar_power || 0) / 1000;
    const batteryPowerKw = (live.battery_power || 0) / 1000;
    const gridPowerKw = (live.grid_power || 0) / 1000;
    const loadPowerKw = Math.abs(live.load_power || 0) / 1000;
    
    let dailyTotals = {
      solarExported: 0,
      homeFromGrid: 0,
      homeFromSolar: 0,
      homeFromBattery: 0,
      batteryFromSolar: 0,
      batteryFromGrid: 0,
      gridExportedFromSolar: 0,
      gridImported: 0,
      totalHomeUsage: 0,
      totalBatteryCharge: 0
    };
    
    if (calendarData.response && calendarData.response.time_series) {
      calendarData.response.time_series.forEach(interval => {
        dailyTotals.solarExported += (interval.solar_energy_exported || 0) / 1000;
        dailyTotals.homeFromGrid += (interval.consumer_energy_imported_from_grid || 0) / 1000;
        dailyTotals.homeFromSolar += (interval.consumer_energy_imported_from_solar || 0) / 1000;
        dailyTotals.homeFromBattery += (interval.consumer_energy_imported_from_battery || 0) / 1000;
        dailyTotals.batteryFromSolar += (interval.battery_energy_imported_from_solar || 0) / 1000;
        dailyTotals.batteryFromGrid += (interval.battery_energy_imported_from_grid || 0) / 1000;
        dailyTotals.gridExportedFromSolar += (interval.grid_energy_exported_from_solar || 0) / 1000;
        dailyTotals.gridImported += (interval.grid_energy_imported || 0) / 1000;
        dailyTotals.totalHomeUsage += (interval.total_home_usage || 0) / 1000;
        dailyTotals.totalBatteryCharge += (interval.total_battery_charge || 0) / 1000;
      });
    }
    
    let peakValues = {
      solar: solarPowerKw,
      home: loadPowerKw,
      grid: Math.abs(gridPowerKw),
      battery: Math.abs(batteryPowerKw)
    };

    if (calendarData.response && calendarData.response.time_series) {
      calendarData.response.time_series.forEach(interval => {
        const solarPowerW = (interval.solar_energy_exported || 0) * 12;
        const homePowerW = (interval.total_home_usage || 0) * 12;
        const gridPowerW = (interval.grid_energy_imported || 0) * 12;
        const batteryChargeW = (interval.total_battery_charge || 0) * 12;
    
        peakValues.solar = Math.max(peakValues.solar, solarPowerW / 1000);
        peakValues.home = Math.max(peakValues.home, homePowerW / 1000);
        peakValues.grid = Math.max(peakValues.grid, gridPowerW / 1000);
        peakValues.battery = Math.max(peakValues.battery, batteryChargeW / 1000);
      });
    }
    
    const dashboardData = {
      system: {
        operational: true,
        connected: true,
        siteName: site.site_name || CONFIG.siteName,
        siteId: appData.energySiteId,
        lastRefresh: new Date().toLocaleString(),
        lastTokenExchange: appData.lastTokenRefresh ? new Date(appData.lastTokenRefresh).toLocaleString() : 'Never',
        nextTokenExchange: appData.lastTokenRefresh ? getNextTokenExchange(appData.lastTokenRefresh) : 'Unknown',
        lastHistoryCollected: lastHistoryDate || 'No history yet'
      },
      
      battery: {
        charging: batteryPowerKw < -0.1,
        chargingKwh: batteryPowerKw < -0.1 ? Math.abs(batteryPowerKw).toFixed(1) : '0.0',
        dischargingKwh: batteryPowerKw > 0.1 ? batteryPowerKw.toFixed(1) : '0.0',
        charge: live.percentage_charged ? Math.round(live.percentage_charged) : 0,
        reserve: site.backup_reserve_percent || 20
      },
      
      solar: {
        currentKwh: solarPowerKw.toFixed(1),
        peakKwh: peakValues.solar.toFixed(1),
        todayKwh: dailyTotals.solarExported.toFixed(1),
        homeKwh: dailyTotals.homeFromSolar.toFixed(1),
        gridKwh: dailyTotals.gridExportedFromSolar.toFixed(1),
        batteryKwh: dailyTotals.batteryFromSolar.toFixed(1)
      },
      
      home: {
        currentKwh: loadPowerKw.toFixed(1),
        peakKwh: peakValues.home.toFixed(1),
        todayKwh: dailyTotals.totalHomeUsage.toFixed(1),
        solarKwh: dailyTotals.homeFromSolar.toFixed(1),
        gridKwh: dailyTotals.homeFromGrid.toFixed(1),
        batteryKwh: dailyTotals.homeFromBattery.toFixed(1)
      },
      
      grid: {
        currentKwh: Math.abs(gridPowerKw).toFixed(1),
        peakKwh: peakValues.grid.toFixed(1),
        todayKwh: (dailyTotals.gridImported + dailyTotals.gridExportedFromSolar).toFixed(1),
        exportedKwh: dailyTotals.gridExportedFromSolar.toFixed(1),
        importedKwh: dailyTotals.gridImported.toFixed(1)
      },
      
      site_status: siteStatus.response,
      timestamp: new Date().toISOString()
    };
    
    console.log('✅ Dashboard data compiled');
    res.json(dashboardData);
    
  } catch (error) {
    console.error('Dashboard data error:', error);
    res.status(500).json({ 
      error: error.message,
      system: {
        operational: false,
        connected: false,
        siteName: 'Connection Error',
        siteId: appData.energySiteId,
        lastRefresh: new Date().toLocaleString()
      }
    });
  }
});

ensureAdminUser();

// Calendar history debug endpoint
app.get('/api/debug-calendar-history', requireAuth, async (req, res) => {
  try {
    const now = new Date();
    const startOfDay = new Date(now.getFullYear(), now.getMonth(), now.getDate());
    const startDate = startOfDay.toISOString().split('.')[0] + 'Z';
    const endDate = now.toISOString().split('.')[0] + 'Z';
    
    const calendarData = await teslaApiCall(
      `energy_sites/${appData.energySiteId}/calendar_history?kind=energy&start_date=${startDate}&end_date=${endDate}&period=day&time_zone=Europe/London`
    );
    
    const todayData = calendarData.response?.time_series?.[0];
    
    res.json({
      success: true,
      data: calendarData.response,
      todayBreakdown: todayData
    });
    
  } catch (error) {
    console.error('Calendar history error:', error);
    res.status(500).json({ error: error.message });
  }
});

// Schedule class
class Schedule {
  constructor(id, name, chargeTime, chargeReserve, dischargeTime, dischargeReserve, autoAdjust, userId, timezone = "Europe/London") {
    this.id = id;
    this.name = name;
    this.chargeTime = chargeTime;
    this.chargeReserve = chargeReserve;
    this.dischargeTime = dischargeTime;
    this.dischargeReserve = dischargeReserve;
    this.autoAdjust = autoAdjust;
    this.userId = userId;
    this.timezone = timezone;
    this.isActive = true;
    this.createdAt = new Date();
    this.lastRun = null;
    this.nextRun = null;
  }
}

// Authentication middleware
function requireAuth(req, res, next) {
  const token = req.query.token || req.headers['x-session-token'];
  
  if (!token) {
    return res.redirect(`https://${CONFIG.appDomain}/login`);
  }

  const session = activeSessions.get(token);
  if (!session || session.expires < new Date()) {
    if (session) {
      activeSessions.delete(token);
    }
    return res.redirect(`https://${CONFIG.appDomain}/login`);
  }

  // Extend session on each request
  const expiryTime = (CONFIG.longSessionUsername && session.username === CONFIG.longSessionUsername)
    ? 90 * 24 * 60 * 60 * 1000  // 90 days for special user
    : 24 * 60 * 60 * 1000;       // 24 hours for others
  
  session.expires = new Date(Date.now() + expiryTime);
  activeSessions.set(token, session);

  req.user = session;
  req.username = session.username;
  next();
}

// Demo mode middleware
function requireWriteAccess(req, res, next) {
  if (req.user.role === 'demo') {
    return res.status(403).json({ error: 'Demo accounts have read-only access' });
  }
  next();
}

// Admin middleware
function requireAdmin(req, res, next) {
  const token = req.query.token;
  
  if (!token) {
    return res.status(401).json({ error: 'Authentication required' });
  }

  const session = activeSessions.get(token);
  if (!session || session.expires < new Date()) {
    return res.status(401).json({ error: 'Invalid or expired session' });
  }

  if (session.role !== 'admin') {
    return res.status(403).json({ error: 'Admin access required' });
  }

  req.user = session;
  next();
}

app.use(cors());
app.use(express.json());

app.use((req, res, next) => {
  console.log(new Date().toISOString() + ' - ' + req.method + ' ' + req.path);
  next();
});

function hashPassword(password, salt) {
  return crypto.pbkdf2Sync(password, salt, 10000, 64, 'sha512').toString('hex');
}

function generateSessionToken() {
  return crypto.randomBytes(32).toString('hex');
}

function getNextTokenExchange(lastRefreshTime) {
  if (!lastRefreshTime) return 'Unknown';
  
  const refreshInterval = 6 * 60 * 60 * 1000;
  const lastRefresh = new Date(lastRefreshTime);
  const nextRefresh = new Date(lastRefresh.getTime() + refreshInterval);
  const now = new Date();
  
  if (nextRefresh <= now) {
    return 'Due now';
  }
  
  return nextRefresh.toLocaleString();
}

function generateScheduleId() {
  return 'sched_' + Date.now() + '_' + Math.random().toString(36).substr(2, 9);
}

function getNextRunTime(timeString, timezone = 'Europe/London') {
  const [hours, minutes] = timeString.split(':').map(Number);
  const now = new Date();
  const nextRun = new Date();
  
  nextRun.setHours(hours, minutes, 0, 0);
  
  if (nextRun <= now) {
    nextRun.setDate(nextRun.getDate() + 1);
  }
  
  return nextRun;
}

async function executeScheduleAction(scheduleId, action, reservePercent) {
  console.log(`🔋 EXECUTING ${action.toUpperCase()}: Schedule ${scheduleId} at ${new Date().toISOString()}`);
  console.log(`Setting backup reserve to ${reservePercent}%`);
  
  try {
    await teslaApiCall(`energy_sites/${appData.energySiteId}/backup`, {
      method: 'POST',
      body: JSON.stringify({ backup_reserve_percent: reservePercent })
    });
    console.log(`✅ Successfully set ${action} reserve to ${reservePercent}%`);
    
    db.run('UPDATE schedules SET lastRun = ? WHERE id = ?', [new Date().toISOString(), scheduleId]);
    
  } catch (error) {
    console.error(`❌ Failed to execute ${action} for schedule ${scheduleId}:`, error);
  }
}

async function startBatteryMonitoring(scheduleId, targetReserve) {
  const monitoringInterval = setInterval(async () => {
    try {
      const schedule = appData.schedules.get(scheduleId);
      if (!schedule || !schedule.isActive) {
        clearInterval(monitoringInterval);
        return;
      }

      const statusData = await teslaApiCall(`energy_sites/${appData.energySiteId}/live_status`);
      const batteryLevel = statusData.response.percentage_charged;
      
      console.log(`Battery monitoring for ${schedule.name}: Current level ${batteryLevel}%, Target charge: ${schedule.chargeReserve}%`);
      
      if (batteryLevel >= (schedule.chargeReserve - 2)) {
        console.log(`Battery reached target for ${schedule.name}, adjusting reserve to ${targetReserve}%`);
        
        await teslaApiCall(
          `energy_sites/${appData.energySiteId}/backup`,
          'POST',
          { backup_reserve_percent: targetReserve }
        );

        console.log(`Auto-adjustment completed for ${schedule.name}`);
        clearInterval(monitoringInterval);
      }
    } catch (error) {
      console.error('Error in battery monitoring:', error);
      clearInterval(monitoringInterval);
    }
  }, 60000);

  setTimeout(() => {
    clearInterval(monitoringInterval);
  }, 12 * 60 * 60 * 1000);
}

async function scheduleJob(schedule) {
  console.log(`🔧 Setting up cron jobs for schedule: ${schedule.name}`);
  console.log(`🕐 Current server time: ${new Date().toISOString()}`);
  console.log(`🌍 Target timezone: ${schedule.timezone}`);
  
  const [chargeHours, chargeMinutes] = schedule.chargeTime.split(':');
  const [dischargeHours, dischargeMinutes] = schedule.dischargeTime.split(':');
  
  const chargeCron = `${chargeMinutes} ${chargeHours} * * *`;
  const dischargeCron = `${dischargeMinutes} ${dischargeHours} * * *`;
  
  const chargeJob = cron.schedule(chargeCron, async () => {
    console.log(`🔋 EXECUTING CHARGE: ${schedule.name} at ${new Date().toISOString()}`);
    
    try {
      await teslaApiCall(
        `energy_sites/${appData.energySiteId}/backup`, 
        'POST', 
        { backup_reserve_percent: schedule.chargeReserve }
      );
      console.log(`✅ Successfully set charge reserve to ${schedule.chargeReserve}%`);
      
      if (schedule.autoAdjust) {
        console.log(`🔍 Starting battery monitoring for auto-adjust to ${schedule.dischargeReserve}%`);
        startBatteryMonitoring(schedule.id, schedule.dischargeReserve);
      }
      
      db.run('UPDATE schedules SET lastRun = ? WHERE id = ?', [new Date().toISOString(), schedule.id]);
    } catch (error) {
      console.error(`❌ Failed to execute charge for ${schedule.name}:`, error);
    }
  }, {
    timezone: schedule.timezone
  });
  
  const dischargeJob = cron.schedule(dischargeCron, async () => {
    console.log(`⚡ EXECUTING DISCHARGE: ${schedule.name} at ${new Date().toISOString()}`);
    
    try {
      await teslaApiCall(
        `energy_sites/${appData.energySiteId}/backup`, 
        'POST', 
        { backup_reserve_percent: schedule.dischargeReserve }
      );
      console.log(`✅ Successfully set discharge reserve to ${schedule.dischargeReserve}%`);
      db.run('UPDATE schedules SET lastRun = ? WHERE id = ?', [new Date().toISOString(), schedule.id]);
    } catch (error) {
      console.error(`❌ Failed to execute discharge for ${schedule.name}:`, error);
    }
  }, {
    timezone: schedule.timezone
  });
  
  appData.scheduleJobs.set(schedule.id, { chargeJob, dischargeJob });
  chargeJob.start();
  dischargeJob.start();

  console.log(`✅ Started timezone-aware cron jobs for schedule: ${schedule.name}`);
}

// Save single schedule to SQLite
function saveScheduleToDatabase(schedule) {
  return new Promise((resolve, reject) => {
    const query = `
      INSERT OR REPLACE INTO schedules (
        id, name, chargeTime, chargeReserve, dischargeTime, dischargeReserve,
        autoAdjust, timezone, isActive, userId, createdAt, lastRun, nextRun
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `;
    
    const values = [
      schedule.id,
      schedule.name,
      schedule.chargeTime,
      schedule.chargeReserve,
      schedule.dischargeTime,
      schedule.dischargeReserve,
      schedule.autoAdjust ? 1 : 0,
      schedule.timezone,
      schedule.isActive ? 1 : 0,
      schedule.userId,
      schedule.createdAt instanceof Date ? schedule.createdAt.toISOString() : schedule.createdAt,
      schedule.lastRun instanceof Date ? schedule.lastRun.toISOString() : schedule.lastRun,
      schedule.nextRun instanceof Date ? schedule.nextRun.toISOString() : schedule.nextRun
    ];
    
    db.run(query, values, function(err) {
      if (err) {
        console.error('Error saving schedule to database:', err);
        return reject(err);
      }
      console.log(`Schedule ${schedule.name} saved to database`);
      resolve();
    });
  });
}

// Delete schedule from SQLite
async function deleteScheduleFromDatabase(scheduleId) {
  return new Promise((resolve, reject) => {
    const db = new sqlite3.Database(SCHEDULES_DB);
    
    db.run("DELETE FROM schedules WHERE id = ?", [scheduleId], function(err) {
      if (err) {
        console.error('Error deleting schedule:', err);
        db.close();
        return reject(err);
      }
      console.log(`Schedule ${scheduleId} deleted from database`);
      db.close();
      resolve();
    });
  });
}

// Load tokens from database
async function loadTokensFromDatabase() {
  return new Promise((resolve, reject) => {
    db.get('SELECT * FROM tokens WHERE id = 1', (err, row) => {
      if (err) {
        console.error('Error loading tokens:', err);
        return reject(err);
      }
      
      if (row) {
        appData.accessToken = row.accessToken;
        appData.refreshToken = row.refreshToken;
        appData.lastTokenRefresh = row.lastTokenRefresh;
        appData.clientId = row.clientId;
        appData.clientSecret = row.clientSecret;
        appData.energySiteId = row.energySiteId || CONFIG.energySiteId;
        appData.partnerToken = row.partnerToken;
        appData.siteName = row.siteName;
        
        console.log('Loaded tokens from database');
      } else {
        console.log('No tokens found in database');
      }
      
      resolve(row);
    });
  });
}

// Save tokens to database
async function saveTokensToDatabase() {
  return new Promise((resolve, reject) => {
    db.run('DROP TABLE IF EXISTS tokens', (err) => {
      if (err) {
        console.error('Error dropping tokens table:', err);
        return reject(err);
      }
      
      db.run(`
        CREATE TABLE tokens (
          id INTEGER PRIMARY KEY,
          accessToken TEXT,
          refreshToken TEXT,
          lastTokenRefresh TEXT,
          clientId TEXT,
          clientSecret TEXT,
          energySiteId INTEGER,
          partnerToken TEXT,
          siteName TEXT,
          createdAt DATETIME DEFAULT CURRENT_TIMESTAMP,
          updatedAt DATETIME DEFAULT CURRENT_TIMESTAMP
        )
      `, (err) => {
        if (err) {
          console.error('Error creating tokens table:', err);
          return reject(err);
        }
        
        const query = `
          INSERT OR REPLACE INTO tokens (
            id, accessToken, refreshToken, lastTokenRefresh, 
            clientId, clientSecret, energySiteId, partnerToken, siteName, updatedAt
          ) VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        `;
        
        const values = [
          appData.accessToken,
          appData.refreshToken,
          appData.lastTokenRefresh,
          appData.clientId,
          appData.clientSecret,
          appData.energySiteId,
          appData.partnerToken,
          appData.siteName,
          new Date().toISOString()
        ];
        
        db.run(query, values, function(err) {
          if (err) {
            console.error('Error saving tokens to database:', err);
            return reject(err);
          }
          console.log('Tokens saved to database successfully');
          resolve();
        });
      });
    });
  });
}

// Weather data fetching
async function getWeatherData(date) {
  try {
    const lat = CONFIG.homeLat;
    const lon = CONFIG.homeLon;
    
    const weatherUrl = `https://api.open-meteo.com/v1/forecast?latitude=${lat}&longitude=${lon}&daily=temperature_2m_max,temperature_2m_min,precipitation_sum,cloudcover_mean,weathercode&start_date=${date}&end_date=${date}&timezone=Europe/London`;
    
    const response = await fetch(weatherUrl);
    const data = await response.json();
    
    if (data.daily) {
      const weatherCode = data.daily.weathercode?.[0];
      let condition = 'Clear';
      
      if (weatherCode !== undefined) {
        if (weatherCode === 0) condition = 'Clear';
        else if (weatherCode <= 3) condition = 'Partly Cloudy';
        else if (weatherCode <= 49) condition = 'Foggy';
        else if (weatherCode <= 69) condition = 'Rainy';
        else if (weatherCode <= 79) condition = 'Snowy';
        else if (weatherCode <= 99) condition = 'Stormy';
      }

      return {
        tempHigh: data.daily.temperature_2m_max[0],
        tempLow: data.daily.temperature_2m_min[0],
        precipitation: data.daily.precipitation_sum[0],
        cloudCover: data.daily.cloudcover_mean[0],
        condition: condition
      };
    }
    
    return null;
  } catch (error) {
    console.error('Error fetching weather data:', error);
    return null;
  }
}

async function captureDailyHistory(dateString = null) {
  try {
    const targetDate = dateString ? new Date(dateString + 'T12:00:00Z') : new Date();
    const dateStr = targetDate.toISOString().split('T')[0];
    
    console.log(`📊 Capturing energy history for ${dateStr}...`);
    
    const startDate = dateStr + 'T00:00:00Z';
    const endDate = dateStr + 'T23:59:59Z';
    
    const calendarData = await teslaApiCall(
      `energy_sites/${appData.energySiteId}/calendar_history?kind=energy&start_date=${startDate}&end_date=${endDate}&period=day&time_zone=Europe/London`
    );

    let dailyTotals = {
      totalHomeUsage: 0,
      totalSolarGeneration: 0,
      totalGridImport: 0,
      totalGridExport: 0,
      totalBatteryCharge: 0,
      totalBatteryDischarge: 0,
      solarToHome: 0,
      solarToBattery: 0,
      solarToGrid: 0
    };
    
    let peakValues = {
      solar: 0,
      home: 0,
      grid: 0
    };
    
    if (calendarData.response && calendarData.response.time_series) {
      calendarData.response.time_series.forEach(interval => {
        dailyTotals.totalHomeUsage += (interval.consumer_energy_imported_from_grid || 0) / 1000 +
                                       (interval.consumer_energy_imported_from_solar || 0) / 1000 +
                                       (interval.consumer_energy_imported_from_battery || 0) / 1000;
        
        dailyTotals.totalSolarGeneration += (interval.total_solar_generation || interval.solar_energy_exported || 0) / 1000;
        dailyTotals.solarToHome += (interval.consumer_energy_imported_from_solar || 0) / 1000;
        dailyTotals.solarToBattery += (interval.battery_energy_imported_from_solar || 0) / 1000;
        dailyTotals.solarToGrid += (interval.grid_energy_exported_from_solar || 0) / 1000;
        
        dailyTotals.totalGridImport += (interval.grid_energy_imported || 0) / 1000;
        dailyTotals.totalGridExport += (interval.grid_energy_exported_from_solar || 0) / 1000 +
                                        (interval.grid_energy_exported_from_battery || 0) / 1000;
        
        dailyTotals.totalBatteryCharge += (interval.battery_energy_imported_from_grid || 0) / 1000 +
                                           (interval.battery_energy_imported_from_solar || 0) / 1000;
        dailyTotals.totalBatteryDischarge += (interval.battery_energy_exported || 0) / 1000;
        
        const solarPowerKw = ((interval.solar_energy_exported || 0) +
                              (interval.consumer_energy_imported_from_solar || 0) +
                              (interval.battery_energy_imported_from_solar || 0)) * 12 / 1000;
        
        const homePowerKw = ((interval.consumer_energy_imported_from_grid || 0) +
                             (interval.consumer_energy_imported_from_solar || 0) +
                             (interval.consumer_energy_imported_from_battery || 0)) * 12 / 1000;
        
        const gridPowerKw = (interval.grid_energy_imported || 0) * 12 / 1000;
        
        peakValues.solar = Math.max(peakValues.solar, solarPowerKw);
        peakValues.home = Math.max(peakValues.home, homePowerKw);
        peakValues.grid = Math.max(peakValues.grid, gridPowerKw);
      });
    }
    
    const weather = await getWeatherData(dateStr);

    const tomorrow = new Date();
    tomorrow.setDate(tomorrow.getDate() + 1);
    const tomorrowStr = tomorrow.toISOString().split('T')[0];
    const forecast = await getWeatherData(tomorrowStr);
    
    db.run(`
      INSERT OR REPLACE INTO daily_energy_history 
      (date, peak_home_load, total_home_usage, peak_solar_generation, total_solar_generation,
      peak_grid_import, total_grid_import, total_grid_export, battery_charged, battery_discharged,
      solar_to_home, solar_to_battery, solar_to_grid,
      weather_temp_high, weather_temp_low, weather_condition, precipitation, cloud_cover,
      forecast_temp_high, forecast_temp_low, forecast_condition, forecast_precipitation, forecast_cloud_cover,
      day_of_week)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `, [
      dateStr,
      peakValues.home,
      dailyTotals.totalHomeUsage,
      peakValues.solar,
      dailyTotals.totalSolarGeneration,
      peakValues.grid,
      dailyTotals.totalGridImport,
      dailyTotals.totalGridExport,
      dailyTotals.totalBatteryCharge,
      dailyTotals.totalBatteryDischarge,
      dailyTotals.solarToHome,
      dailyTotals.solarToBattery,
      dailyTotals.solarToGrid,
      weather?.tempHigh,
      weather?.tempLow,
      weather?.condition,
      weather?.precipitation,
      weather?.cloudCover,
      forecast?.tempHigh,
      forecast?.tempLow,
      forecast?.condition,
      forecast?.precipitation,
      forecast?.cloudCover,
      targetDate.getDay()
    ], (err) => {
      if (err) {
        console.error('Error saving daily history:', err);
      } else {
        console.log(`✅ Captured history for ${dateStr}`);
      }
    });
    
  } catch (error) {
    console.error('Error capturing daily history:', error);
  }
}

// Daily history cron job
cron.schedule('55 23 * * *', async () => {
  await captureDailyHistory();
  
  if (kustoSync) {
    try {
      const lastSyncedDate = await kustoSync.getLastSyncedDate();
      await kustoSync.syncNewData(lastSyncedDate || '2000-01-01');
    } catch (error) {
      console.error('Kusto sync failed:', error);
    }
  }
}, {
  timezone: 'Europe/London'
});

console.log('✅ Daily history capture & Kusto sync cron job scheduled');

// Session renewal endpoint
app.post('/api/renew-session', requireAuth, (req, res) => {
  const newToken = generateSessionToken();
  const sessionExpiry = new Date(Date.now() + 24 * 60 * 60 * 1000);
  
  activeSessions.set(newToken, {
    username: req.user.username,
    expires: sessionExpiry
  });
  
  activeSessions.delete(req.query.token);
  
  res.json({ newToken });
});

app.post('/api/logout', (req, res) => {
  const token = req.query.token;
  if (token) {
    activeSessions.delete(token);
    console.log('Session terminated');
  }
  res.json({ success: true });
});

// Tesla API call wrapper
async function teslaApiCall(endpoint, method = 'GET', body = null) {
  if (!appData.accessToken) {
    throw new Error('No access token available');
  }

  const url = `https://fleet-api.prd.eu.vn.cloud.tesla.com/api/1/${endpoint}`;
  const options = {
    method,
    headers: {
      'Authorization': 'Bearer ' + appData.accessToken,
      'Content-Type': 'application/json'
    }
  };

  if (body && method !== 'GET') {
    options.body = JSON.stringify(body);
  }

  const response = await fetch(url, options);
  
  if (!response.ok) {
    const errorText = await response.text();
    throw new Error(`Tesla API Error ${response.status}: ${errorText}`);
  }

  return await response.json();
}

// User validation
app.post('/api/validate-user', (req, res) => {
  const { username, password } = req.body;
  
  if (!username || !password) {
    return res.status(400).json({ error: 'Username and password required' });
  }
  
  const normalizedUsername = username.toLowerCase();
  
  db.get('SELECT * FROM users WHERE LOWER(username) = ? AND is_active = 1', [normalizedUsername], (err, user) => {
    if (err) {
      console.error('Database error during login:', err);
      return res.status(500).json({ error: 'System error' });
    }
    
    if (!user) {
      return res.status(401).json({ error: 'Invalid credentials' });
    }
    
    const hashedPassword = hashPassword(password, user.salt);
    if (hashedPassword !== user.passwordHash) {
      return res.status(401).json({ error: 'Invalid credentials' });
    }
    
    db.run('UPDATE users SET last_login = ? WHERE username = ?', [new Date().toISOString(), username]);
    
    const sessionToken = generateSessionToken();
    const expiryTime = (CONFIG.longSessionUsername && username === CONFIG.longSessionUsername)
      ? 90 * 24 * 60 * 60 * 1000
      : 24 * 60 * 60 * 1000;

    const sessionExpiry = new Date(Date.now() + expiryTime);
    
    activeSessions.set(sessionToken, {
      username: username,
      role: user.role,
      expires: sessionExpiry
    });
    
    console.log('User logged in:', username, 'Role:', user.role);
    
    res.json({
      success: true,
      sessionToken: sessionToken,
      expires: sessionExpiry.toISOString(),
      dashboardUrl: `https://${CONFIG.appDomain}/?token=${sessionToken}`
    });
  });
});

// Get current user's role
app.get('/api/user/role', requireAuth, (req, res) => {
  const username = req.username;
  db.get('SELECT role FROM users WHERE LOWER(username) = LOWER(?)', [username], (err, row) => {
    if (err || !row) {
      return res.json({ role: 'user' });
    }
    res.json({ role: row.role });
  });
});

// Password change endpoint
app.post('/api/change-password', requireAuth, requireWriteAccess, (req, res) => {
  const { currentPassword, newPassword } = req.body;
  
  if (!currentPassword || !newPassword) {
    return res.status(400).json({ error: 'Current and new password required' });
  }
  
  if (newPassword.length < 8) {
    return res.status(400).json({ error: 'Password must be at least 8 characters' });
  }
  
  db.get('SELECT * FROM users WHERE username = ?', [req.user.username], (err, user) => {
    if (err || !user) {
      return res.status(500).json({ error: 'User not found' });
    }
    
    const currentHash = hashPassword(currentPassword, user.salt);
    if (currentHash !== user.passwordHash) {
      return res.status(401).json({ error: 'Current password incorrect' });
    }
    
    const newSalt = crypto.randomBytes(16).toString('hex');
    const newHash = hashPassword(newPassword, newSalt);
    
    db.run('UPDATE users SET passwordHash = ?, salt = ? WHERE username = ?', 
      [newHash, newSalt, req.user.username], (updateErr) => {
        if (updateErr) {
          return res.status(500).json({ error: 'Failed to update password' });
        }
        
        console.log('Password updated for user:', req.user.username);
        res.json({ success: true, message: 'Password updated successfully' });
      });
  });
});

// Set demo role endpoint
app.post('/api/admin/set-demo-role', requireAuth, requireAdmin, (req, res) => {
  const username = req.body.username;
  
  db.run('UPDATE users SET role = ? WHERE username = ?', ['demo', username], function(err) {
    if (err) {
      console.error('Error updating role:', err);
      return res.status(500).json({ error: 'Failed to update role' });
    }
    res.json({ success: true, message: `Updated ${username} to demo role` });
  });
});

// Create new user (admin only)
app.post('/api/admin/users', requireAuth, requireAdmin, requireWriteAccess, (req, res) => {
  const { username, password, email, role } = req.body;
  
  if (!username || !password) {
    return res.status(400).json({ error: 'Username and password required' });
  }
  
  if (password.length < 8) {
    return res.status(400).json({ error: 'Password must be at least 8 characters' });
  }
  
  const normalizedUsername = username.toLowerCase();
  const salt = crypto.randomBytes(16).toString('hex');
  const passwordHash = hashPassword(password, salt);
  
  db.run(`
    INSERT INTO users (username, passwordHash, salt, email, role)
    VALUES (?, ?, ?, ?, ?)
  `, [normalizedUsername, passwordHash, salt, email || null, role || 'user'], (err) => {
    if (err) {
      if (err.message.includes('UNIQUE')) {
        return res.status(400).json({ error: 'Username already exists' });
      }
      console.error('Error creating user:', err);
      return res.status(500).json({ error: 'Failed to create user' });
    }
    
    console.log('New user created:', normalizedUsername, 'Role:', role || 'user');
    res.json({ 
      success: true, 
      message: 'User created successfully',
      username: normalizedUsername
    });
  });
});

// List all users (admin only)
app.get('/api/admin/users', requireAuth, requireAdmin, (req, res) => {
  db.all(`
    SELECT username, email, role, created_at, last_login, is_active 
    FROM users 
    ORDER BY created_at DESC
  `, (err, users) => {
    if (err) {
      console.error('Error retrieving users:', err);
      return res.status(500).json({ error: 'Failed to retrieve users' });
    }
    res.json({ users });
  });
});

// Toggle user active status (admin only)
app.post('/api/admin/users/:username/toggle', requireAuth, requireAdmin, (req, res) => {
  const targetUsername = req.params.username.toLowerCase();
  
  if (targetUsername === req.user.username) {
    return res.status(400).json({ error: 'Cannot deactivate your own account' });
  }
  
  db.get('SELECT is_active FROM users WHERE username = ?', [targetUsername], (err, user) => {
    if (err || !user) {
      return res.status(404).json({ error: 'User not found' });
    }
    
    const newStatus = user.is_active ? 0 : 1;
    
    db.run('UPDATE users SET is_active = ? WHERE username = ?', [newStatus, targetUsername], (updateErr) => {
      if (updateErr) {
        return res.status(500).json({ error: 'Failed to update user status' });
      }
      
      console.log('User', targetUsername, newStatus ? 'activated' : 'deactivated');
      res.json({ success: true, is_active: newStatus });
    });
  });
});

// Delete user (admin only)
app.delete('/api/admin/users/:username', requireAuth, requireAdmin, requireWriteAccess, (req, res) => {
  const targetUsername = req.params.username.toLowerCase();
  
  if (targetUsername === req.user.username) {
    return res.status(400).json({ error: 'Cannot delete your own account' });
  }
  
  db.run('DELETE FROM users WHERE username = ?', [targetUsername], function(err) {
    if (err) {
      console.error('Error deleting user:', err);
      return res.status(500).json({ error: 'Failed to delete user' });
    }
    
    if (this.changes === 0) {
      return res.status(404).json({ error: 'User not found' });
    }
    
    console.log('User deleted:', targetUsername);
    res.json({ success: true });
  });
});

// Admin: Export daily energy data as CSV
app.get('/api/admin/export-data', requireAuth, requireAdmin, (req, res) => {
  const { startDate, endDate } = req.query;
  
  let query = 'SELECT * FROM daily_energy_history';
  let params = [];
  
  if (startDate && endDate) {
    query += ' WHERE date BETWEEN ? AND ? ORDER BY date ASC';
    params = [startDate, endDate];
  } else if (startDate) {
    query += ' WHERE date >= ? ORDER BY date ASC';
    params = [startDate];
  } else if (endDate) {
    query += ' WHERE date <= ? ORDER BY date ASC';
    params = [endDate];
  } else {
    query += ' ORDER BY date ASC';
  }
  
  db.all(query, params, (err, rows) => {
    if (err) {
      console.error('Export error:', err);
      return res.status(500).json({ error: 'Database error' });
    }
    
    if (!rows || rows.length === 0) {
      return res.status(404).json({ error: 'No data found for the selected date range' });
    }
    
    const headers = Object.keys(rows[0]).join(',');
    const csvRows = rows.map(row => 
      Object.values(row).map(val => 
        typeof val === 'string' && val.includes(',') ? `"${val}"` : val
      ).join(',')
    );
    
    const csv = [headers, ...csvRows].join('\n');
    
    res.setHeader('Content-Type', 'text/csv');
    res.setHeader('Content-Disposition', `attachment; filename="powerwall-data-${startDate || 'all'}-to-${endDate || 'all'}.csv"`);
    res.send(csv);
  });
});

// Session validation
app.get('/api/validate-session/:token', (req, res) => {
  const token = req.params.token;
  const session = activeSessions.get(token);
  
  if (!session || session.expires < new Date()) {
    if (session) {
      activeSessions.delete(token);
    }
    return res.status(401).json({ valid: false });
  }
  
  res.json({
    valid: true,
    username: session.username,
    expires: session.expires.toISOString()
  });
});

// Token status check
app.get('/api/token-status/:domain', (req, res) => {
  const hasValidToken = !!(appData.accessToken && appData.refreshToken);
  res.json({
    hasValidToken,
    domain: req.params.domain,
    lastRefresh: appData.lastTokenRefresh,
    energySiteId: appData.energySiteId
  });
});

// Health check endpoint
app.get('/health', requireAuth, async (req, res) => {
  const lastHistoryDate = await new Promise((resolve) => {
    db.get('SELECT date FROM daily_energy_history ORDER BY created_at DESC LIMIT 1', (err, row) => {
      if (err || !row) {
        resolve(null);
      } else {
        resolve(row.date);
      }
    });
  });
  
  res.json({ 
    status: 'ok', 
    timestamp: new Date().toISOString(),
    hasToken: !!appData.accessToken,
    hasRefreshToken: !!appData.refreshToken,
    siteName: appData.siteName,
    scheduleCount: appData.powerSchedules.size,
    hasPartnerToken: !!appData.partnerToken,
    registeredDomains: Array.from(appData.registeredDomains),
    activeSessions: activeSessions.size,
    energySiteId: appData.energySiteId,
    lastTokenRefresh: appData.lastTokenRefresh,
    lastDataUpdate: appData.lastDataUpdate,
    activeSchedules: Array.from(appData.powerSchedules.values()).filter(s => s.isActive).length,
    lastTokenExchange: appData.lastTokenRefresh ? new Date(appData.lastTokenRefresh).toLocaleString() : 'Never',
    nextTokenExchange: appData.lastTokenRefresh ? getNextTokenExchange(appData.lastTokenRefresh) : 'Unknown'
  });
});

// Complete auth endpoint
app.get('/complete-auth', async (req, res) => {
  const { code, domain, client_id, client_secret, redirect_uri } = req.query;
  
  if (!code || !domain || !client_id || !client_secret || !redirect_uri) {
    return res.status(400).send('<h1>Missing Parameters</h1><a href="/">Return</a>');
  }
  
  try {
    console.log('Starting Fleet API authentication for domain:', domain);
    appData.clientId = client_id;
    appData.clientSecret = client_secret;

    // Get partner token
    const partnerResponse = await fetch('https://fleet-auth.prd.vn.cloud.tesla.com/oauth2/v3/token', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        grant_type: 'client_credentials',
        client_id: client_id,
        client_secret: client_secret,
        scope: 'openid offline_access user_data energy_device_data energy_cmds',
        audience: 'https://fleet-api.prd.eu.vn.cloud.tesla.com'
      })
    });

    if (!partnerResponse.ok) throw new Error('Partner token failed');
    
    const partnerData = await partnerResponse.json();
    appData.partnerToken = partnerData.access_token;
    console.log('Partner token obtained');

    // Register endpoint
    if (!appData.registeredDomains.has(domain)) {
      const registerResponse = await fetch('https://fleet-api.prd.eu.vn.cloud.tesla.com/api/1/partner_accounts', {
        method: 'POST',
        headers: {
          'Authorization': 'Bearer ' + appData.partnerToken,
          'Content-Type': 'application/json'
        },
        body: JSON.stringify({
          client_id: client_id,
          client_secret: client_secret,
          code: '',
          domain: domain
        })
      });

      if (registerResponse.ok) {
        appData.registeredDomains.add(domain);
        console.log('Endpoint registered for domain:', domain);
      }
    }

    // Exchange code for token
    const tokenResponse = await fetch('https://fleet-auth.prd.vn.cloud.tesla.com/oauth2/v3/token', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        grant_type: 'authorization_code',
        client_id: client_id,
        client_secret: client_secret,
        audience: 'https://fleet-api.prd.eu.vn.cloud.tesla.com',
        redirect_uri: redirect_uri,
        code: code,
        scope: 'openid offline_access energy_device_data energy_cmds'
      })
    });

    if (!tokenResponse.ok) throw new Error('Token exchange failed');
    
    const tokenData = await tokenResponse.json();
    appData.accessToken = tokenData.access_token;
    appData.refreshToken = tokenData.refresh_token;
    appData.lastTokenRefresh = new Date().toISOString();
    await saveTokensToDatabase();
    console.log('Access token obtained and saved to database');

    // Get energy site
    const productsResponse = await fetch('https://fleet-api.prd.eu.vn.cloud.tesla.com/api/1/products', {
      headers: {
        'Authorization': 'Bearer ' + appData.accessToken,
        'Content-Type': 'application/json'
      }
    });

    let foundEnergySite = appData.energySiteId;
    if (productsResponse.ok) {
      const productsData = await productsResponse.json();
      if (productsData.response) {
        const energyProducts = productsData.response.filter(p => p.resource_type === 'battery');
        if (energyProducts.length > 0) {
          foundEnergySite = energyProducts[0].energy_site_id;
          appData.energySiteId = foundEnergySite;
          appData.siteName = energyProducts[0].site_name;
          await saveTokensToDatabase();
          console.log('Confirmed energy site:', foundEnergySite);
        }
      }
    }

    res.send(`
      <!DOCTYPE html>
      <html>
      <head>
        <title>Tesla Authentication Complete</title>
        <style>
          body { font-family: -apple-system, BlinkMacSystemFont, sans-serif; background: #1a1a1a; color: white; display: flex; justify-content: center; align-items: center; min-height: 100vh; margin: 0; }
          .card { background: #2a2a2a; padding: 40px; border-radius: 16px; text-align: center; max-width: 500px; }
          .success-icon { font-size: 48px; margin-bottom: 20px; }
          h1 { margin: 0 0 10px 0; }
          p { color: #888; }
        </style>
      </head>
      <body>
        <div class="card">
          <div class="success-icon">✅</div>
          <h1>Tesla Authentication Complete!</h1>
          <p>Your Powerwall controller is now connected. Redirecting to dashboard...</p>
          <script>
            setTimeout(() => {
              window.location.href = '/?token=${req.query.token}';
            }, 3000);
          </script>
        </div>
      </body>
      </html>
    `);

  } catch (error) {
    console.error('Auth error:', error);
    res.status(500).send('<h1>Authentication Failed</h1><p>' + error.message + '</p><a href="/">Try Again</a>');
  }
});

// Token refresh
async function refreshAccessToken() {
  if (!appData.refreshToken) {
    console.error('No refresh token available');
    return false;
  }
  
  try {
    console.log('Refreshing access token...');
    
    const response = await fetch('https://fleet-auth.prd.vn.cloud.tesla.com/oauth2/v3/token', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        grant_type: 'refresh_token',
        client_id: appData.clientId,
        client_secret: appData.clientSecret,
        refresh_token: appData.refreshToken
      })
    });
    
    const data = await response.json();
    
    if (!response.ok) {
      console.error('Token refresh failed:', data);
      return false;
    }
    
    appData.accessToken = data.access_token;
    if (data.refresh_token) {
      appData.refreshToken = data.refresh_token;
    }
    appData.lastTokenRefresh = new Date().toISOString();
    await saveTokensToDatabase();
    console.log('Token refreshed successfully');
    return true;
    
  } catch (error) {
    console.error('Token refresh error:', error);
    return false;
  }
}

// Manual token refresh
app.post('/api/refresh-token', requireAuth, async (req, res) => {
  const success = await refreshAccessToken();
  res.json({ 
    success, 
    lastRefresh: appData.lastTokenRefresh,
    hasToken: !!appData.accessToken 
  });
});

// POWERWALL CONTROL ENDPOINTS

// Get comprehensive Powerwall status
app.get('/api/powerwall/status', requireAuth, async (req, res) => {
  try {
    const [siteStatus, liveStatus, siteConfig] = await Promise.all([
      teslaApiCall(`energy_sites/${appData.energySiteId}/site_status`),
      teslaApiCall(`energy_sites/${appData.energySiteId}/live_status`),
      teslaApiCall(`energy_sites/${appData.energySiteId}/site_info`)
    ]);
    
    if (siteConfig.response && siteConfig.response.site_name) {
      appData.siteName = siteConfig.response.site_name;
    }
    
    const combinedData = {
      site_status: siteStatus.response,
      live_status: liveStatus.response,
      site_info: siteConfig.response,
      timestamp: new Date().toISOString()
    };

    appData.powerwallData = combinedData;
    appData.lastDataUpdate = new Date().toISOString();

    res.json(combinedData);
  } catch (error) {
    console.error('Powerwall status error:', error);
    res.status(500).json({ error: error.message });
  }
});

// Set backup reserve level
app.post('/api/powerwall/backup-reserve', requireAuth, requireWriteAccess, async (req, res) => {
  const { backup_reserve_percent } = req.body;
  
  if (backup_reserve_percent < 0 || backup_reserve_percent > 100) {
    return res.status(400).json({ error: 'Backup reserve must be between 0 and 100' });
  }

  try {
    const result = await teslaApiCall(
      `energy_sites/${appData.energySiteId}/backup`,
      'POST',
      { backup_reserve_percent }
    );
    
    console.log(`Backup reserve set to ${backup_reserve_percent}%`);
    res.json({ success: true, result });
  } catch (error) {
    console.error('Backup reserve error:', error);
    res.status(500).json({ error: error.message });
  }
});

// Set operating mode
app.post('/api/powerwall/operating-mode', requireAuth, requireWriteAccess, async (req, res) => {
  const { default_real_mode } = req.body;
  
  const validModes = ['self_consumption', 'backup', 'autonomous'];
  if (!validModes.includes(default_real_mode)) {
    return res.status(400).json({ error: 'Invalid operating mode' });
  }

  try {
    const result = await teslaApiCall(
      `energy_sites/${appData.energySiteId}/operation`,
      'POST',
      { default_real_mode }
    );
    
    console.log(`Operating mode set to ${default_real_mode}`);
    res.json({ success: true, result });
  } catch (error) {
    console.error('Operating mode error:', error);
    res.status(500).json({ error: error.message });
  }
});

// Storm watch control
app.post('/api/powerwall/storm-watch', requireAuth, requireWriteAccess, async (req, res) => {
  const { enabled } = req.body;

  try {
    const result = await teslaApiCall(
      `energy_sites/${appData.energySiteId}/storm_mode`,
      'POST',
      { enabled }
    );
    
    console.log(`Storm watch ${enabled ? 'enabled' : 'disabled'}`);
    res.json({ success: true, result });
  } catch (error) {
    console.error('Storm watch error:', error);
    res.status(500).json({ error: error.message });
  }
});

// Time-based control scheduling
app.post('/api/powerwall/time-based-control', requireWriteAccess, async (req, res) => {
  const { tbc_enabled, tbc_configuration } = req.body;

  try {
    const result = await teslaApiCall(
      `energy_sites/${appData.energySiteId}/time_based_control`,
      'POST',
      { tbc_enabled, tbc_configuration }
    );
    
    console.log(`Time-based control ${tbc_enabled ? 'enabled' : 'disabled'}`);
    res.json({ success: true, result });
  } catch (error) {
    console.error('Time-based control error:', error);
    res.status(500).json({ error: error.message });
  }
});

// Get energy history
app.get('/api/powerwall/history', async (req, res) => {
  const { kind = 'energy', period = 'day' } = req.query;

  try {
    const result = await teslaApiCall(
      `energy_sites/${appData.energySiteId}/history?kind=${kind}&period=${period}`
    );
    
    res.json(result);
  } catch (error) {
    console.error('Energy history error:', error);
    res.status(500).json({ error: error.message });
  }
});

// Main dashboard route - redirect to login if no Tesla tokens
app.get('/', requireAuth, (req, res) => {
  if (!appData.accessToken || !appData.refreshToken) {
    console.log('No Tesla tokens available, redirecting to login for SSO setup');
    return res.redirect(`https://${CONFIG.appDomain}/login?sso_required=true&token=${req.query.token}`);
  }
  
  // Serve dashboard HTML (abbreviated for length - use your full dashboard HTML here)
  res.send(`<!DOCTYPE html>
<html>
<head>
    <meta name="viewport" content="width=device-width, initial-scale=1.0">    
    <title>Tesla Powerwall Controller</title>
    <style>
      body { font-family: -apple-system, BlinkMacSystemFont, sans-serif; background: #000; color: #fff; padding: 20px; }
      .container { max-width: 1000px; margin: 0 auto; }
    </style>
</head>
<body>
    <div class="container">
        <h1>Tesla Powerwall Controller</h1>
        <p>Dashboard loaded successfully. Site: ${appData.siteName || CONFIG.siteName}</p>
        <!-- Add your full dashboard HTML here -->
    </div>
</body>
</html>`);
});

// Schedule manager route
app.get('/schedules-manager', requireAuth, (req, res) => {
  const token = req.query.token;
  
  res.send(`<!DOCTYPE html>
<html>
<head>
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Powerwall Schedule Manager</title>
    <style>
      body { font-family: -apple-system, BlinkMacSystemFont, sans-serif; background: #000; color: #fff; padding: 20px; }
      .container { max-width: 1000px; margin: 0 auto; }
    </style>
</head>
<body>
    <div class="container">
        <h1>Schedule Manager</h1>
        <a href="/?token=${token}">← Back to Dashboard</a>
        <!-- Add your schedule manager HTML here -->
    </div>
</body>
</html>`);
});

// Set up cron jobs
cron.schedule('0 */6 * * *', async () => {
  if (appData.refreshToken) {
    console.log('Running scheduled token refresh...');
    await refreshAccessToken();
  }
});

cron.schedule('*/5 * * * *', async () => {
  if (appData.accessToken && appData.energySiteId) {
    try {
      console.log('Updating Powerwall data...');
      await teslaApiCall(`energy_sites/${appData.energySiteId}/live_status`)
        .then(data => {
          appData.powerwallData = { ...appData.powerwallData, live_status: data.response };
          appData.lastDataUpdate = new Date().toISOString();
        });
    } catch (error) {
      console.error('Scheduled data update error:', error);
    }
  }
});

// Test capture endpoint
app.post('/api/admin/test-capture', requireAuth, requireAdmin, async (req, res) => {
  try {
    console.log('Manual test capture triggered by admin');
    await captureDailyHistory();
    res.json({ success: true, message: 'Data capture completed!' });
  } catch (error) {
    console.error('Test capture error:', error);
    res.status(500).json({ success: false, error: error.message });
  }
});

// Get all schedules for user
app.get('/api/schedules', requireAuth, (req, res) => {
  db.all('SELECT * FROM schedules ORDER BY createdAt DESC', [], (err, rows) => {
    if (err) {
      console.error('Error loading schedules:', err);
      return res.status(500).json({ error: 'Failed to load schedules' });
    }
    
    const schedules = rows.map(row => ({
      ...row,
      isActive: Boolean(row.isActive),
      autoAdjust: Boolean(row.autoAdjust)
    }));
    
    res.json(schedules);
  });
});

// Debug history endpoint
app.get('/api/debug-history', requireAuth, (req, res) => {
  db.all('SELECT * FROM daily_energy_history ORDER BY date DESC LIMIT 10', (err, rows) => {
    if (err) {
      console.error('Error querying history:', err);
      return res.status(500).json({ error: err.message });
    }
    
    res.json({
      count: rows.length,
      data: rows
    });
  });
});

// Kusto sync endpoints
app.get('/api/kusto/sync-all', requireAuth, async (req, res) => {
  if (!kustoSync) {
    return res.status(500).json({ error: 'Kusto not configured' });
  }
  
  try {
    const result = await kustoSync.syncAllData();
    res.json(result);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.get('/api/kusto/sync-new', requireAuth, async (req, res) => {
  if (!kustoSync) {
    return res.status(500).json({ error: 'Kusto not configured' });
  }
  
  try {
    const lastSyncedDate = await kustoSync.getLastSyncedDate();
    const result = await kustoSync.syncNewData(lastSyncedDate || '2000-01-01');
    res.json(result);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// Weather endpoints
app.get('/api/weather', requireAuth, async (req, res) => {
  try {
    const date = req.query.date || new Date().toISOString().split('T')[0];
    const weather = await getWeatherData(date);
    res.json(weather);
  } catch (error) {
    console.error('Weather API error:', error);
    res.status(500).json({ error: 'Failed to fetch weather' });
  }
});

app.get('/api/weather/current', requireAuth, async (req, res) => {
  try {
    function getWeatherDescription(code) {
      const weatherCodes = {
        0: 'Clear sky', 1: 'Mainly clear', 2: 'Partly cloudy', 3: 'Overcast',
        45: 'Foggy', 48: 'Depositing rime fog', 51: 'Light drizzle', 53: 'Moderate drizzle',
        55: 'Dense drizzle', 61: 'Slight rain', 63: 'Moderate rain', 65: 'Heavy rain',
        71: 'Slight snow', 73: 'Moderate snow', 75: 'Heavy snow', 80: 'Slight rain showers',
        81: 'Moderate rain showers', 82: 'Violent rain showers', 95: 'Thunderstorm',
        96: 'Thunderstorm with slight hail', 99: 'Thunderstorm with heavy hail'
      };
      return weatherCodes[code] || 'Unknown';
    }
    
    const url = `https://api.open-meteo.com/v1/forecast?latitude=${CONFIG.homeLat}&longitude=${CONFIG.homeLon}&current=temperature_2m,relative_humidity_2m,apparent_temperature,weathercode,windspeed_10m&timezone=Europe/London`;
    
    const response = await fetch(url);
    const data = await response.json();
    
    if (data.current) {
      res.json({
        temp: data.current.temperature_2m,
        feelsLike: data.current.apparent_temperature,
        humidity: data.current.relative_humidity_2m,
        windSpeed: data.current.windspeed_10m,
        condition: getWeatherDescription(data.current.weathercode)
      });
    } else {
      res.status(500).json({ error: 'No current weather data' });
    }
  } catch (error) {
    console.error('Error fetching current weather:', error);
    res.status(500).json({ error: 'Failed to fetch current weather' });
  }
});

// Historical data endpoint
app.get('/api/historical-data', requireAuth, async (req, res) => {
  try {
    const mode = req.query.mode;
    const date = req.query.date;
    
    if (mode === 'daily') {
      db.get(`SELECT * FROM daily_energy_history WHERE date = ?`, [date], (err, row) => {
        if (err) {
          console.error('Error fetching daily data:', err);
          return res.status(500).json({ error: 'Database error' });
        }
        if (!row) {
          return res.status(404).json({ error: 'No data for this date' });
        }
        res.json(row);
      });
      
    } else if (mode === 'weekly') {
      const endDate = new Date(date);
      const startDate = new Date(endDate);
      startDate.setDate(startDate.getDate() - 6);
      
      const startDateStr = startDate.toISOString().split('T')[0];
      
      db.all(`
        SELECT * FROM daily_energy_history 
        WHERE date >= ? AND date <= ?
        ORDER BY date ASC
      `, [startDateStr, date], (err, rows) => {
        if (err) {
          console.error('Error fetching weekly data:', err);
          return res.status(500).json({ error: 'Database error' });
        }
        if (!rows || rows.length === 0) {
          return res.status(404).json({ error: 'No data for this week' });
        }
        
        const weekData = {
          startDate: startDateStr,
          endDate: date,
          totalHomeUsage: 0,
          totalSolarGeneration: 0,
          totalGridImport: 0,
          totalGridExport: 0,
          totalBatteryCharged: 0,
          totalBatteryDischarged: 0,
          totalSolarToHome: 0,
          totalSolarToBattery: 0,
          totalSolarToGrid: 0,
          peakHomeLoad: 0,
          peakSolarGeneration: 0,
          peakGridImport: 0,
          avgTempHigh: 0,
          avgTempLow: 0,
          conditions: []
        };
        
        rows.forEach(row => {
          weekData.totalHomeUsage += row.total_home_usage || 0;
          weekData.totalSolarGeneration += row.total_solar_generation || 0;
          weekData.totalGridImport += row.total_grid_import || 0;
          weekData.totalGridExport += row.total_grid_export || 0;
          weekData.totalBatteryCharged += row.battery_charged || 0;
          weekData.totalBatteryDischarged += row.battery_discharged || 0;
          weekData.totalSolarToHome += row.solar_to_home || 0;
          weekData.totalSolarToBattery += row.solar_to_battery || 0;
          weekData.totalSolarToGrid += row.solar_to_grid || 0;
          
          weekData.peakHomeLoad = Math.max(weekData.peakHomeLoad, row.peak_home_load || 0);
          weekData.peakSolarGeneration = Math.max(weekData.peakSolarGeneration, row.peak_solar_generation || 0);
          weekData.peakGridImport = Math.max(weekData.peakGridImport, row.peak_grid_import || 0);
          
          weekData.avgTempHigh += row.weather_temp_high || 0;
          weekData.avgTempLow += row.weather_temp_low || 0;
          
          if (row.weather_condition) {
            weekData.conditions.push(row.weather_condition);
          }
        });
        
        const dayCount = rows.length;
        weekData.avgTempHigh = weekData.avgTempHigh / dayCount;
        weekData.avgTempLow = weekData.avgTempLow / dayCount;
        
        const conditionCounts = {};
        weekData.conditions.forEach(c => {
          conditionCounts[c] = (conditionCounts[c] || 0) + 1;
        });
        weekData.mostCommonCondition = Object.keys(conditionCounts).reduce((a, b) => 
          conditionCounts[a] > conditionCounts[b] ? a : b, 
          weekData.conditions[0] || 'Unknown'
        );
        
        delete weekData.conditions;
        
        res.json(weekData);
      });
      
    } else {
      res.status(400).json({ error: 'Invalid mode. Use "daily" or "weekly"' });
    }
    
  } catch (error) {
    console.error('Error in historical-data endpoint:', error);
    res.status(500).json({ error: 'Server error' });
  }
});

// Manual history capture
app.get('/api/capture-history-now', requireAuth, async (req, res) => {
  try {
    const targetDate = req.query.date;
    await captureDailyHistory(targetDate);
    res.json({ success: true, message: 'History capture completed' });
  } catch (error) {
    res.status(500).json({ success: false, error: error.message });
  }
});

// Create new schedule
app.post('/api/schedules', requireAuth, requireWriteAccess, async (req, res) => {
  try {
    const { name, chargeTime, chargeReserve, dischargeTime, dischargeReserve, autoAdjust, timezone } = req.body;
    
    const scheduleId = generateScheduleId();
    
    if (!name || !chargeTime || !dischargeTime || chargeReserve == null || dischargeReserve == null) {
      return res.status(400).json({ error: 'Missing required fields' });
    }
    if (chargeReserve < 0 || chargeReserve > 100 || dischargeReserve < 0 || dischargeReserve > 100) {
      return res.status(400).json({ error: 'Reserve percentages must be between 0 and 100' });
    }
    
    const schedule = {
      id: scheduleId,
      name,
      chargeTime,
      chargeReserve,
      dischargeTime,
      dischargeReserve,
      autoAdjust: autoAdjust || false,
      userId: req.user.username,
      timezone: timezone || "Europe/London",
      isActive: true,
      createdAt: new Date().toISOString(),
      lastRun: null,
      nextRun: null
    };

    await saveScheduleToDatabase(schedule);
    scheduleJob(schedule);
    console.log(`✅ Created and activated schedule: ${schedule.name}`);
    
    res.json({ success: true, schedule });
  } catch (error) {
    console.error('Error creating schedule:', error);
    res.status(500).json({ error: 'Failed to create schedule' });
  }
});

// Update schedule
app.put('/api/schedules/:id', requireAuth, requireWriteAccess, async (req, res) => {
  try {
    const scheduleId = req.params.id;
    const { isActive } = req.body;
    
    db.get('SELECT * FROM schedules WHERE id = ? AND userId = ?', [scheduleId, req.user.username], (err, schedule) => {
      if (err) {
        console.error('Error fetching schedule:', err);
        return res.status(500).json({ error: 'Database error' });
      }
      
      if (!schedule) {
        return res.status(404).json({ error: 'Schedule not found' });
      }
      
      const jobs = appData.scheduleJobs.get(scheduleId);
      if (jobs) {
        jobs.chargeJob.stop();
        jobs.dischargeJob.stop();
        appData.scheduleJobs.delete(scheduleId);
      }
      
      db.run('UPDATE schedules SET isActive = ? WHERE id = ?', [isActive ? 1 : 0, scheduleId], function(err) {
        if (err) {
          console.error('Error updating schedule active status:', err);
          return res.status(500).json({ error: 'Failed to update schedule' });
        }
        
        if (isActive) {
          db.get('SELECT * FROM schedules WHERE id = ?', [scheduleId], (err, updatedSchedule) => {
            if (!err && updatedSchedule) {
              scheduleJob(updatedSchedule);
              console.log(`Re-registered cron job for schedule: ${updatedSchedule.name}`);
            }
          });
        }
        
        res.json({ success: true });
      });
    });
    
  } catch (error) {
    console.error('Error updating schedule:', error);
    res.status(500).json({ error: 'Failed to update schedule' });
  }
});

// Delete schedule
app.delete('/api/schedules/:id', requireAuth, requireWriteAccess, async (req, res) => {
  try {
    const scheduleId = req.params.id;
    
    db.get('SELECT * FROM schedules WHERE id = ? AND userId = ?', [scheduleId, req.user.username], (err, schedule) => {
      if (err) {
        console.error('Error fetching schedule:', err);
        return res.status(500).json({ error: 'Database error' });
      }
      
      if (!schedule) {
        return res.status(404).json({ error: 'Schedule not found' });
      }
      
      const jobs = appData.scheduleJobs.get(scheduleId);
      if (jobs) {
        jobs.chargeJob.stop();
        jobs.dischargeJob.stop();
        appData.scheduleJobs.delete(scheduleId);
      }
      
      db.run('DELETE FROM schedules WHERE id = ? AND userId = ?', [scheduleId, req.user.username], function(err) {
        if (err) {
          console.error('Error deleting schedule:', err);
          return res.status(500).json({ error: 'Failed to delete schedule' });
        }
        
        console.log(`✅ Deleted schedule: ${schedule.name}`);
        res.json({ success: true });
      });
    });
    
  } catch (error) {
    console.error('Error deleting schedule:', error);
    res.status(500).json({ error: 'Failed to delete schedule' });
  }
});

// PWA manifest
app.get('/manifest.json', (req, res) => {
  const manifest = {
    "name": "Powerwall Controller",
    "short_name": "Powerwall",
    "description": "Tesla Powerwall monitoring and control system",
    "start_url": "/",
    "scope": "/",
    "display": "standalone",
    "background_color": "#1a1a1a",
    "theme_color": "#4CAF50",
    "orientation": "any",
    "icons": [
      { "src": "/icon-192.png", "sizes": "192x192", "type": "image/png", "purpose": "any maskable" },
      { "src": "/icon-512.png", "sizes": "512x512", "type": "image/png", "purpose": "any maskable" }
    ]
  };
  
  res.setHeader('Content-Type', 'application/json');
  res.json(manifest);
});

// Service worker
app.get('/sw.js', (req, res) => {
  res.setHeader('Content-Type', 'application/javascript');
  res.send(`
    const CACHE_NAME = 'powerwall-v1';
    self.addEventListener('install', event => { self.skipWaiting(); });
    self.addEventListener('activate', event => { self.clients.claim(); });
    self.addEventListener('fetch', event => {
      if (event.request.mode === 'navigate') return;
      event.respondWith(
        caches.match(event.request).then(response => response || fetch(event.request))
      );
    });
  `);
});

app.listen(PORT, () => {
  console.log('Tesla Powerwall Controller running on port ' + PORT);
  console.log('Authentication system enabled');
  console.log('Energy Site ID:', appData.energySiteId || 'Not configured');
});

module.exports = app;
