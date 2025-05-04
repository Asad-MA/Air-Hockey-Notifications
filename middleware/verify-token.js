import dotenv from 'dotenv';
import path from 'path';
import BlacklistedToken from '../models/blacklistToken.js';
import jwt from 'jsonwebtoken';

dotenv.config({ path: path.join("./config/", ".env") });

const secrets = {
    accessSecret: process.env.JWT_ACCESS_SECRET,
    refreshSecret: process.env.JWT_REFRESH_SECRET,
}

export async function verifyToken(token , type="access"){
    // Refresh Token + Access token 

    const blacklisted = await BlacklistedToken.findOne({ token });
    if (blacklisted) {
        console.log("Token is blacklisted!");
        throw new Error("Token has been blacklisted!");
    }
    return jwt.verify(token, secrets[`${type}Secret`]);
}