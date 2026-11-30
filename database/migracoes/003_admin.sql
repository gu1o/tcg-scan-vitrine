-- Login do admin (doc §9.8): o admin é uma conta do portal com esta flag, e entra pelo mesmo login (código + PKCE + cookie).
-- Substitui o ADMIN_TOKEN. O primeiro admin é promovido por `npm run criar-admin -- <email>` (conta já cadastrada em /).
ALTER TABLE streamers ADD COLUMN IF NOT EXISTS admin BOOLEAN NOT NULL DEFAULT FALSE;
