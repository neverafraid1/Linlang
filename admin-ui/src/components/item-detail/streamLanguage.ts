const LANG_MAP: Record<string, string> = {
  und: '',
  zho: '中文', chi: '中文', zh: '中文',
  eng: '英语', en: '英语',
  jpn: '日语', ja: '日语',
  kor: '韩语', ko: '韩语',
  fra: '法语', fre: '法语', fr: '法语',
  deu: '德语', ger: '德语', de: '德语',
  spa: '西班牙语', es: '西班牙语',
  por: '葡萄牙语', pt: '葡萄牙语',
  rus: '俄语', ru: '俄语',
  ita: '意大利语', it: '意大利语',
  ara: '阿拉伯语', ar: '阿拉伯语',
  tha: '泰语', th: '泰语',
  vie: '越南语', vi: '越南语',
}

export function formatLanguage(lang?: string): string {
  if (!lang) return ''
  const mapped = LANG_MAP[lang.toLowerCase()]
  if (mapped === '') return ''
  return mapped || lang.toUpperCase()
}
