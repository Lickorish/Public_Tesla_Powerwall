License
MIT
Disclaimer
This project is not affiliated with Tesla, Inc. Use at your own risk.

Tesla Powerwall Controller
A comprehensive web application for monitoring and controlling Tesla Powerwall systems via the Tesla Fleet API.
Features

Real-time Monitoring: View current solar generation, home usage, battery status, and grid activity
Battery Control: Set backup reserve levels and operating modes
Automated Scheduling: Create schedules to automatically adjust battery settings (e.g., charge at night rates)
Historical Data: Track daily energy usage with weather correlation
Multi-user Support: Admin, user, and demo roles with appropriate permissions
PWA Support: Install as a mobile app on iOS/Android
Weather Integration: Local weather data via Open-Meteo API
Optional Kusto Integration: Long-term analytics storage in Azure Data Explorer

Prerequisites

Node.js 18+
A Tesla account with Powerwall
Tesla Developer account (for Fleet API access)

Setup

Clone the repository

bash   git clone https://github.com/yourusername/powerwall-controller.git
   cd powerwall-controller

Install dependencies

bash   npm install

Configure environment variables

bash   cp .env.example .env
   # Edit .env with your values

Get your Tesla Site ID

Complete Tesla SSO authentication through the app
Or use the Tesla API to list your energy products


Run the application

bash   npm start

Complete Tesla Authentication

Navigate to the app URL
Log in with your admin credentials
Complete Tesla SSO to connect your Powerwall



Environment Variables
VariableRequiredDescriptionPORTNoServer port (default: 3000)APP_DOMAINYesYour app's domain nameTESLA_SITE_IDYesYour Powerwall energy site IDHOME_LATYesHome latitude for weatherHOME_LONYesHome longitude for weatherSITE_NAMENoDisplay name for your siteADMIN_USERNAMEYesInitial admin usernameADMIN_PASSWORDYesInitial admin password
See .env.example for the complete list including optional Kusto integration.
Deployment
Railway.com

Create a new project from your GitHub repo
Add a volume mounted at /app/data
Set environment variables in the Railway dashboard
Deploy

Other Platforms
The app can run on any Node.js hosting platform. Ensure:

Persistent storage for SQLite database
HTTPS for secure authentication
Environment variables are configured

API Endpoints
Authentication

POST /api/validate-user - Login
GET /api/validate-session/:token - Check session
POST /api/logout - Logout

Dashboard

GET /api/dashboard-data - Main dashboard data
GET /api/powerwall/status - Detailed Powerwall status

Controls

POST /api/powerwall/backup-reserve - Set backup reserve %
POST /api/powerwall/operating-mode - Set operating mode
POST /api/powerwall/storm-watch - Toggle storm watch

Schedules

GET /api/schedules - List schedules
POST /api/schedules - Create schedule
PUT /api/schedules/:id - Update schedule
DELETE /api/schedules/:id - Delete schedule

Admin

GET /api/admin/users - List users
POST /api/admin/users - Create user
DELETE /api/admin/users/:username - Delete user
GET /api/admin/export-data - Export CSV data

License
MIT
Disclaimer
This project is not affiliated with Tesla, Inc. Use at your own risk.
