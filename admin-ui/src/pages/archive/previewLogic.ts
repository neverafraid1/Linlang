import type { ArchiveNamingRuleConfig, ArchiveTemplateContext } from '../../api'

type Rules = Pick<ArchiveNamingRuleConfig, 'rewrite_rules' | 'categories' | 'custom_release_groups'>
export interface CategorySample { genres: number[]; language: string; countries: string[] }

const episode = /S(\d{1,4})E(\d{1,4})(?:(?:-E?|E)(\d{1,4}))?/i
const year = /\b(19\d{2}|20\d{2})\b/
const provider = /[{[](tmdb|tvdb|imdb)[-=: ](tt\d+|\d+)[}\]]/gi
const technical = /(?:^|[ ._[(])(?:4320p|2160p|1080p|720p|4k|8k|IMAX|3D|Remux|BluRay|WEB[ .-]?DL|HDR|DoVi|DV|HEVC|AV1|[hx]26[45]|Extended|Director's Cut|Uncut|Unrated)\b/i

function titleOf(stem: string) {
  return stem.replace(provider, '').replace(/_/g, ' ').split(episode)[0].split(year)[0].split(technical)[0]
    .replace(/[._]+/g, ' ').replace(/[\s([\-]+$/, '').trim()
}

function extractGroup(stem: string, custom: string[]) {
  const bare = stem.replace(provider, '').trim()
  const lower = bare.toLowerCase()
  for (const group of custom) {
    if (!group) continue
    const text = group.toLowerCase()
    const bracket = lower.indexOf('[' + text + ']')
    if (bracket >= 0) return { group, name: bare.slice(0, bracket) + bare.slice(bracket + group.length + 2) }
    const start = lower.lastIndexOf(text)
    if (start < 0) continue
    const end = start + text.length
    if ((!start || /[ ._-]/.test(bare[start - 1])) && (end === bare.length || /[ ._-]/.test(bare[end]))) {
      return { group, name: bare.slice(0, start) + bare.slice(end) }
    }
  }
  const suffix = /-(?!DL$|E\d+$)([a-z\d@_]{2,})$/i.exec(bare)
  if (suffix && /[a-z]/i.test(suffix[1]) && !technical.test(suffix[1])
    && (technical.test(bare.slice(0, suffix.index)) || !/[a-z]/.test(suffix[1]))) {
    return { group: suffix[1], name: bare.slice(0, suffix.index) }
  }
  const bracket = Array.from(bare.matchAll(/\[([^\]]+)\]/g))
    .find(([, text]) => /\p{L}/u.test(text) && !technical.test(text) && !episode.test(text))
  if (bracket) return { group: bracket[1], name: bare.replace(bracket[0], '') }
  return { group: undefined, name: bare }
}

function idsFrom(text: string) {
  const ids: Record<string, string> = {}
  for (const [, name, value] of text.matchAll(provider)) {
    const key = name.toLowerCase()
    if (ids[key] && ids[key] !== value) throw new Error('文件名中的提供商 ID 冲突')
    ids[key] = value
  }
  return ids
}

function regex(pattern: string) {
  return new RegExp(pattern.replace(/^\(\?i\)/, ''), pattern.startsWith('(?i)') ? 'giu' : 'gu')
}

// The preview API renders a context, it does not probe or identify a file.
// Parse common filename hints in a worker so user-entered regexes never block the editor.
export function filenamePreview(path: string, config: Rules, sample: CategorySample) {
  const parts = path.trim().split(/[/\\]/)
  const file = parts.pop() ?? ''
  const dot = file.lastIndexOf('.')
  if (dot <= 0 || dot === file.length - 1) throw new Error('请输入包含扩展名的文件名')
  let stem = file.slice(0, dot)
  let ids: Record<string, string> = {}
  for (const folder of parts) ids = { ...ids, ...idsFrom(folder) }
  for (const rule of config.rewrite_rules) {
    ids = { ...ids, ...idsFrom(stem) }
    if ('filename_replace' in rule) {
      const { pattern, replacement } = rule.filename_replace
      if ('literal' in pattern && !pattern.literal) throw new Error('请填写替换匹配词')
      stem = 'literal' in pattern ? stem.split(pattern.literal).join(replacement)
        : stem.replace(regex(pattern.regex), replacement)
      if (stem.length > 4096) throw new Error('替换后的文件名过长')
      continue
    }
    const r = rule.season_episode_offset
    const match = episode.exec(stem)
    if (!match || +match[1] !== r.from_season) continue
    const title = titleOf(extractGroup(stem, config.custom_release_groups).name)
    const pattern = r.match_title_or_pattern
    if ('literal' in pattern ? title.toLowerCase() !== pattern.literal.toLowerCase() : !regex(pattern.regex).test(title)) continue
    const start = +match[2]
    const end = +(match[3] || match[2])
    if (r.episode_range) {
      const [low, high] = r.episode_range
      if (start > high || end < low) continue
      if (start < low || end > high) throw new Error('纠偏范围只覆盖了文件中的部分集号')
    }
    if (start + r.episode_offset < 0 || end + r.episode_offset > 9999) throw new Error('偏移后的集号越界')
    stem = stem.replace(episode, 'S' + r.target_season + 'E' + (start + r.episode_offset)
      + (match[3] ? '-E' + (end + r.episode_offset) : ''))
    if (r.target_provider_id) {
      ids = idsFrom('{' + r.target_provider_id + '}')
      stem = stem.replace(provider, '')
    }
  }
  ids = { ...ids, ...idsFrom(stem) }
  const { group, name } = extractGroup(stem, config.custom_release_groups)
  const span = episode.exec(name)
  const rules = config.categories[span ? 'tv' : 'movie']
  const category = rules.find(r => r.fallback || (
    (!r.genre_ids.length || r.genre_ids.some(id => sample.genres.includes(id))) &&
    (!r.original_language.length || r.original_language.some(v => v.toLowerCase() === sample.language.toLowerCase())) &&
    (!r.origin_country.length || r.origin_country.some(v => sample.countries.some(c => c.toLowerCase() === v.toLowerCase())))
  ))
  const title = titleOf(name)
  if (!title) throw new Error('未解析到标题，请检查样例文件名')
  const context: ArchiveTemplateContext = {
    Title: title, Ext: file.slice(dot + 1), Category: category?.name,
    Year: Number(year.exec(name.replace(/_/g, ' '))?.[1]) || undefined, TmdbId: ids.tmdb, ReleaseGroup: group,
    Episode: span ? { Season: +span[1], Start: +span[2], ...(span[3] ? { End: +span[3] } : {}) } : undefined,
    Edition: /IMAX[. _-]Enhanced|IMAX|3D|Director's Cut|Extended|Uncut|Unrated/i.exec(name)?.[0].replace(/[._-]/, ' '),
    VideoFormat: /4320p|2160p|1080p|720p|4K|8K/i.exec(name)?.[0],
    ResourceType: /Remux|UHD[. ]BluRay|BluRay|WEB[ .-]?DL|HDTV/i.exec(name)?.[0],
    DolbyVision: /DoVi|DV|Dolby[ .]Vision/i.exec(name)?.[0],
    DynamicRange: /HDR10\+?|HDR|HLG/i.exec(name)?.[0],
    ColorDepth: /\d{1,2}bit/i.exec(name)?.[0],
    VideoCodec: /HEVC|AVC|AV1|[hx]\.?26[45]/i.exec(name)?.[0],
    AudioCodec: /TrueHD|DTS-HD MA|DDP|DTS|AAC|Atmos/i.exec(name)?.[0],
    FrameRate: /\d+(?:\.\d+)?fps/i.exec(name)?.[0],
    Subtitle: /CHS|CHT|简中|繁中/i.exec(name)?.[0],
  }
  return { context, ids }
}
