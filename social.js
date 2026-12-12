// .tt <link>  |  .tts <word>  |  .fb <link>
import axios from 'axios';

const SHAGGY = 'https://free.shaggytech.online/api/proxy/v1/social';
const LAKIYA = 'https://api.laksidu.site/api/facebook/dl';
const get = async (url, params) => (await axios.get(url, { params, timeout: 20000 })).data;

async function find(cmd, q) {
  if (cmd === 'fb' || cmd === 'facebook') {
    const d = await get(LAKIYA, { url: q, api_key: process.env.LAKIYA_API_KEY });
    const r = d?.result;
    return { url: r?.downloads?.hd || r?.downloads?.sd, title: r?.title };
  }
  const api_key = process.env.SHAGGY_API_KEY;
  if (cmd === 'tts') {
    const d = await get(`${SHAGGY}/tiktok-search`, { q, api_key });
    const list = d?.result || [];
    const r = list[Math.floor(Math.random() * list.length)];
    return { url: r?.download, title: r?.title };
  }
  const d = await get(`${SHAGGY}/tiktok`, { url: q, api_key });
  return { url: d?.result?.downloads?.no_watermark, title: d?.result?.title };
}

export async function handleSocial(sock, chat, msg, cmd, q, footer) {
  const say = text => sock.sendMessage(chat, { text: text + footer }, { quoted: msg });
  if (!q) return say(cmd === 'tts' ? '❌ Search word ekak denna. Eg: .tts car' : `❌ Link ekak denna. Eg: .${cmd} <link>`);
  try {
    await sock.sendMessage(chat, { react: { text: '⏳', key: msg.key } });
    const { url, title } = await find(cmd, q);
    if (!url) return say('❌ Video eka hambune naha.');
    await sock.sendMessage(chat, { video: { url }, mimetype: 'video/mp4', caption: String(title || '').slice(0, 300) + footer }, { quoted: msg });
    await sock.sendMessage(chat, { react: { text: '✅', key: msg.key } });
  } catch (e) {
    console.error('social:', e?.response?.status || e?.message);
    await say('❌ Download karanna beri una. Passe try karanna.').catch(() => {});
  }
}
