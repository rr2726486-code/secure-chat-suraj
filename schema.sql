-- PostgreSQL Schema for SecureChat Ultra Pro (Made by Suraj)
CREATE TABLE IF NOT EXISTS encrypted_messages (
    id SERIAL PRIMARY KEY,
    room_id VARCHAR(120) NOT NULL,
    sender VARCHAR(80) NOT NULL,
    ciphertext TEXT NOT NULL,
    nonce TEXT NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_encrypted_messages_room ON encrypted_messages(room_id);
