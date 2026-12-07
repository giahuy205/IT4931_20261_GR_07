import { useCallback, useEffect, useState } from 'react';

const API = import.meta.env.VITE_API_URL || 'http://localhost:8000';
const STORAGE_KEY = 'phimmoi-user';

const SAMPLE_PROFILES = [
  { user_id: 1, name: 'Người dùng #1', tag: 'Drama • Comedy', bg: 'linear-gradient(135deg, #e50914, #831010)' },
  { user_id: 12, name: 'Người dùng #12', tag: 'Action • Sci-Fi', bg: 'linear-gradient(135deg, #2563eb, #1e3a8a)' },
  { user_id: 42, name: 'Người dùng #42', tag: 'Classic • Thriller', bg: 'linear-gradient(135deg, #059669, #064e3b)' },
];

async function call(path, options = {}) {
  const response = await fetch(API + path, {
    headers: { 'Content-Type': 'application/json' },
    ...options,
  });
  const body = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(body.detail || 'Không kết nối được tới máy chủ API.');
  return body;
}

const readSession = () => {
  try {
    return JSON.parse(localStorage.getItem(STORAGE_KEY) || 'null');
  } catch {
    return null;
  }
};

function PosterArtwork({ movie, badgeTop, badgeUser }) {
  const [imgFailed, setImgFailed] = useState(false);
  const showImg = Boolean(movie.poster_url) && !imgFailed;

  return (
    <>
      {showImg ? (
        <img
          className="poster-img"
          src={movie.poster_url}
          alt={movie.title}
          loading="lazy"
          onError={() => setImgFailed(true)}
        />
      ) : (
        <div className="poster-fallback">
          <span className="poster-fallback-mark">PHIMMOI</span>
          <div>
            <div className="poster-fallback-title">{movie.title}</div>
            <div className="poster-fallback-year">{movie.year || 'MovieLens'}</div>
          </div>
        </div>
      )}
      {badgeTop && <span className="poster-badge-top">{badgeTop}</span>}
      {badgeUser && <span className="poster-badge-user">{badgeUser}</span>}
    </>
  );
}

function AuthScreen({ onAuth }) {
  const [creating, setCreating] = useState(false);
  const [customId, setCustomId] = useState('');
  const [displayName, setDisplayName] = useState('');
  const [error, setError] = useState('');
  const [loading, setLoading] = useState(false);

  async function loginById(uid) {
    setError('');
    setLoading(true);
    try {
      const profile = await call('/api/auth/login', {
        method: 'POST',
        body: JSON.stringify({ user_id: Number(uid) }),
      });
      await onAuth(profile);
    } catch (err) {
      setError(err.message);
    } finally {
      setLoading(false);
    }
  }

  async function submitRegister(e) {
    e.preventDefault();
    setError('');
    setLoading(true);
    try {
      const profile = await call('/api/auth/register', {
        method: 'POST',
        body: JSON.stringify({ display_name: displayName }),
      });
      await onAuth(profile);
    } catch (err) {
      setError(err.message);
    } finally {
      setLoading(false);
    }
  }

  return (
    <main className="auth-screen">
      <header className="auth-header">
        <div className="brand">
          <span className="brand-mark">P</span>
          PHIMMOI
        </div>
      </header>

      <section className="auth-center">
        {!creating ? (
          <>
            <h1>Ai đang xem?</h1>
            <p className="auth-sub">Chọn một hồ sơ mẫu hoặc nhập User ID để bắt đầu trải nghiệm</p>

            <div className="profiles-grid">
              {SAMPLE_PROFILES.map((p) => (
                <button
                  key={p.user_id}
                  className="profile-tile"
                  disabled={loading}
                  onClick={() => loginById(p.user_id)}
                >
                  <div className="profile-avatar" style={{ background: p.bg }}>
                    #{p.user_id}
                  </div>
                  <span className="profile-name">{p.name}</span>
                  <span className="profile-tag">{p.tag}</span>
                </button>
              ))}

              <button
                className="profile-tile"
                disabled={loading}
                onClick={() => {
                  setCreating(true);
                  setError('');
                }}
              >
                <div className="profile-avatar add-avatar">+</div>
                <span className="profile-name">Tạo hồ sơ mới</span>
                <span className="profile-tag">Cold-Start Onboarding</span>
              </button>
            </div>

            <div className="id-login-box">
              <form
                className="id-login-form"
                onSubmit={(e) => {
                  e.preventDefault();
                  if (customId) loginById(customId);
                }}
              >
                <input
                  type="number"
                  min="1"
                  required
                  value={customId}
                  onChange={(e) => setCustomId(e.target.value)}
                  placeholder="Hoặc nhập User ID khác (ví dụ: 7, 25, 100)..."
                />
                <button className="btn-red" disabled={loading}>
                  Vào xem
                </button>
              </form>
              {error && <div className="auth-error">{error}</div>}
            </div>
          </>
        ) : (
          <div className="register-card">
            <h2>Tạo hồ sơ mới</h2>
            <p>Khởi tạo hồ sơ mới để chọn thể loại yêu thích và nhận gợi ý cá nhân hóa ngay lập tức.</p>
            <form onSubmit={submitRegister}>
              <input
                required
                maxLength={60}
                value={displayName}
                onChange={(e) => setDisplayName(e.target.value)}
                placeholder="Nhập tên hiển thị..."
              />
              {error && <div className="auth-error" style={{ marginBottom: 12 }}>{error}</div>}
              <div className="register-actions">
                <button className="btn-red" disabled={loading} style={{ flex: 1, justifyContent: 'center' }}>
                  {loading ? 'Đang tạo...' : 'Tiếp tục'}
                </button>
                <button
                  type="button"
                  className="btn-glass"
                  onClick={() => {
                    setCreating(false);
                    setError('');
                  }}
                >
                  Quay lại
                </button>
              </div>
            </form>
          </div>
        )}
      </section>
    </main>
  );
}

function StarSvg({ fillPercent, size = 30, uid }) {
  const gradId = `star-grad-${uid}`;
  return (
    <svg width={size} height={size} viewBox="0 0 24 24" aria-hidden="true">
      <defs>
        <linearGradient id={gradId} x1="0%" y1="0%" x2="100%" y2="0%">
          <stop offset={`${fillPercent}%`} stopColor="#f5c518" />
          <stop offset={`${fillPercent}%`} stopColor="#3f3f46" />
        </linearGradient>
      </defs>
      <path
        fill={`url(#${gradId})`}
        d="M12 2.2l2.92 5.92 6.53.95-4.72 4.6 1.11 6.5L12 17.1l-5.84 3.07 1.11-6.5-4.72-4.6 6.53-.95L12 2.2z"
      />
    </svg>
  );
}

function StarRating({ value, onChange, disabled = false, readOnly = false, size = 30, idPrefix = 'r' }) {
  const [hoverVal, setHoverVal] = useState(null);
  const displayVal = hoverVal !== null ? hoverVal : Number(value || 0);

  return (
    <div style={{ display: 'inline-flex', alignItems: 'center', gap: 12 }}>
      <div
        className="star-picker"
        onMouseLeave={() => !readOnly && setHoverVal(null)}
      >
        {[1, 2, 3, 4, 5].map((star) => {
          const fillPercent = displayVal >= star ? 100 : displayVal >= star - 0.5 ? 50 : 0;
          return (
            <span
              key={star}
              className={`star-slot ${!readOnly && !disabled ? 'interactive' : ''}`}
              style={{ width: size, height: size }}
            >
              <StarSvg fillPercent={fillPercent} size={size} uid={`${idPrefix}-${star}`} />
              {!readOnly && !disabled && (
                <>
                  <button
                    type="button"
                    className="star-hit left"
                    title={`Chấm ${(star - 0.5).toFixed(1)} sao`}
                    onMouseEnter={() => setHoverVal(star - 0.5)}
                    onClick={() => onChange(star - 0.5)}
                  />
                  <button
                    type="button"
                    className="star-hit right"
                    title={`Chấm ${star.toFixed(1)} sao`}
                    onMouseEnter={() => setHoverVal(star)}
                    onClick={() => onChange(star)}
                  />
                </>
              )}
            </span>
          );
        })}
      </div>
      <span className="star-score-label">
        {displayVal > 0 ? `${displayVal.toFixed(1)} ★` : 'Chưa chấm'}
      </span>
    </div>
  );
}

function MovieCard({ movie, onSelect, onQuickRate, quickOnboarding = false }) {
  const scoreVal = movie.user_rating || movie.score || movie.average_rating;
  const badgeTop = scoreVal ? `★ ${Number(scoreVal).toFixed(1)}` : null;
  const badgeUser = movie.user_rating ? `Đã chấm ${movie.user_rating.toFixed(1)}★` : null;

  return (
    <article className="mcard" onClick={() => onSelect(movie)}>
      <div className="poster-box">
        <PosterArtwork movie={movie} badgeTop={badgeTop} badgeUser={badgeUser} />
        {!quickOnboarding && onQuickRate && (
          <div className="poster-hover-bar" onClick={(e) => e.stopPropagation()}>
            {movie.user_rating ? (
              <>
                <span style={{ fontSize: 11, color: '#f5c518', fontWeight: 700 }}>
                  ★ {Number(movie.user_rating).toFixed(1)}
                </span>
                <button
                  className="edit-chip-btn"
                  onClick={() => onSelect({ ...movie, _startEdit: true })}
                >
                  ✎ Sửa
                </button>
              </>
            ) : (
              <>
                <div className="star-strip" title="Chấm nhanh">
                  {[1, 2, 3, 4, 5].map((star) => (
                    <button
                      key={star}
                      className="star-mini"
                      onClick={() => onQuickRate(movie.movie_id, star)}
                      title={`Chấm ${star}.0 sao`}
                    >
                      ★
                    </button>
                  ))}
                </div>
                <button className="btn-link" style={{ color: '#fff', fontSize: 11 }} onClick={() => onSelect(movie)}>
                  Chi tiết
                </button>
              </>
            )}
          </div>
        )}
      </div>

      <div className="mcard-body">
        <h3 className="mcard-title">{movie.title}</h3>
        <div className="mcard-sub">
          {movie.year ? `${movie.year} • ` : ''}
          {movie.genres || 'Chưa phân loại'}
        </div>
        {quickOnboarding && onQuickRate && (
          <div className="quick-rate-row" onClick={(e) => e.stopPropagation()}>
            <button className="qr-5" onClick={() => onQuickRate(movie.movie_id, 5.0)}>
              Rất thích 5★
            </button>
            <button className="qr-4" onClick={() => onQuickRate(movie.movie_id, 4.0)}>
              Hay 4★
            </button>
            <button className="qr-1" onClick={() => onQuickRate(movie.movie_id, 1.5)}>
              Bỏ qua
            </button>
          </div>
        )}
      </div>
    </article>
  );
}

function MovieDetailModal({ movie, onClose, onRate }) {
  const [saving, setSaving] = useState(false);
  const [savedScore, setSavedScore] = useState(movie?.user_rating || null);
  const [isEditing, setIsEditing] = useState(!movie?.user_rating || Boolean(movie?._startEdit));

  if (!movie) return null;

  const matchPct = movie.score ? Math.min(99, Math.max(60, Math.round((movie.score / 5.0) * 100))) : null;

  async function handleRate(val) {
    setSaving(true);
    try {
      await onRate(movie.movie_id, val);
      setSavedScore(val);
      setIsEditing(false);
    } finally {
      setSaving(false);
    }
  }

  return (
    <div className="modal-backdrop" onClick={onClose}>
      <div className="modal-card" onClick={(e) => e.stopPropagation()}>
        <button className="modal-close" onClick={onClose} title="Đóng">
          ×
        </button>

        <div className="modal-banner">
          {movie.poster_url && (
            <div className="modal-banner-bg" style={{ backgroundImage: `url(${movie.poster_url})` }} />
          )}
          <div className="modal-banner-grad" />

          <div className="modal-poster">
            <PosterArtwork movie={movie} />
          </div>

          <div className="modal-head">
            <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
              {matchPct && <span className="pill pill-green">{matchPct}% Phù hợp</span>}
              {movie.year && <span className="pill">{movie.year}</span>}
            </div>
            <h2>{movie.title}</h2>
            <div style={{ fontSize: 13, color: '#b3b3b3' }}>{movie.genres || 'Chưa phân loại'}</div>
          </div>
        </div>

        <div className="modal-body">
          <div style={{ display: 'flex', gap: 16, flexWrap: 'wrap', fontSize: 13, color: '#d4d4d4' }}>
            {movie.score > 0 && (
              <span>
                Dự đoán hệ thống: <b style={{ color: '#46d369' }}>★ {Number(movie.score).toFixed(2)}</b>
              </span>
            )}
            {movie.average_rating > 0 && (
              <span>
                Trung bình cộng đồng: <b style={{ color: '#f5c518' }}>★ {Number(movie.average_rating).toFixed(2)}</b>{' '}
                <span style={{ color: '#888' }}>({Number(movie.rating_count || 0).toLocaleString('vi-VN')} lượt)</span>
              </span>
            )}
          </div>

          {savedScore && !isEditing ? (
            <div className="rated-summary-box">
              <div>
                <div style={{ fontSize: 11, fontWeight: 700, color: '#b3b3b3', marginBottom: 6 }}>
                  ĐÁNH GIÁ CỦA BẠN
                </div>
                <StarRating value={savedScore} readOnly size={26} idPrefix={`ro-${movie.movie_id}`} />
              </div>
              <button className="btn-glass" onClick={() => setIsEditing(true)}>
                ✎ Sửa đánh giá
              </button>
            </div>
          ) : (
            <div>
              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 10 }}>
                <span style={{ fontSize: 12, fontWeight: 700, color: '#b3b3b3' }}>
                  {savedScore ? 'CHỌN SỐ SAO MỚI (HỖ TRỢ NỬA SAO 0.5★)' : 'CHẤM SAO CHO PHIM NÀY (HỖ TRỢ NỬA SAO 0.5★)'}
                </span>
                {savedScore && (
                  <button className="btn-link" onClick={() => setIsEditing(false)}>
                    Hủy
                  </button>
                )}
              </div>
              <div className="star-picker-wrap">
                <StarRating
                  value={savedScore || 0}
                  onChange={handleRate}
                  disabled={saving}
                  size={32}
                  idPrefix={`edit-${movie.movie_id}`}
                />
                <span style={{ fontSize: 12, color: '#888' }}>
                  {saving ? 'Đang lưu...' : 'Bấm nửa trái/phải của ngôi sao để chấm'}
                </span>
              </div>
            </div>
          )}
        </div>
      </div>
    </div>
  );
}

export default function App() {
  const [user, setUser] = useState(readSession);
  const [page, setPage] = useState('home');
  const [items, setItems] = useState([]);
  const [searchResults, setSearchResults] = useState([]);
  const [searching, setSearching] = useState(false);
  const [history, setHistory] = useState([]);
  const [historySort, setHistorySort] = useState('recent');
  const [historyGenre, setHistoryGenre] = useState('all');
  const [query, setQuery] = useState('');
  const [source, setSource] = useState('');
  const [meta, setMeta] = useState(null);
  const [notice, setNotice] = useState('');
  const [busy, setBusy] = useState(false);
  const [showScrollTop, setShowScrollTop] = useState(false);

  const [genres, setGenres] = useState([]);
  const [likedGenres, setLikedGenres] = useState([]);
  const [excludedGenres, setExcludedGenres] = useState([]);
  const [onboardingMovies, setOnboardingMovies] = useState([]);
  const [showFilterDrawer, setShowFilterDrawer] = useState(false);

  const [streamData, setStreamData] = useState(null);
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [selectedMovie, setSelectedMovie] = useState(null);

  const authenticate = useCallback((profile, targetPage = 'home') => {
    setUser(profile);
    localStorage.setItem(STORAGE_KEY, JSON.stringify(profile));
    setPage(targetPage);
  }, []);

  const refresh = useCallback(async (profile) => {
    const [recs, hist, prefs] = await Promise.all([
      call(`/api/users/${profile.user_id}/recommendations?limit=16`),
      call(`/api/users/${profile.user_id}/history`),
      call(`/api/users/${profile.user_id}/preferences`),
    ]);
    setItems(recs.items || []);
    setSource(recs.source || '');
    setMeta(recs.meta || null);
    setHistory(hist.items || []);
    setLikedGenres(prefs.liked_genres || []);
    setExcludedGenres(prefs.excluded_genres || []);
    return recs;
  }, []);

  const loadOnboarding = useCallback(async (uid, liked, excluded) => {
    const res = await call(`/api/users/${uid}/onboarding/movies`, {
      method: 'POST',
      body: JSON.stringify({ liked_genres: liked, excluded_genres: excluded, limit: 8 }),
    });
    setOnboardingMovies(res.items || []);
  }, []);

  const loadStreaming = useCallback(async () => {
    try {
      const res = await call('/api/streaming/trending');
      setStreamData(res);
    } catch {
      // ignore silent polling errors
    }
  }, []);

  useEffect(() => {
    if (!user) return;
    setBusy(true);
    Promise.all([
      call(`/api/users/${user.user_id}/profile`),
      call('/api/genres'),
    ])
      .then(async ([profile, gRes]) => {
        setGenres(gRes.items || []);
        authenticate(profile, profile.is_new ? 'onboarding' : 'home');
        await Promise.all([refresh(profile), loadStreaming()]);
      })
      .catch(() => {
        localStorage.removeItem(STORAGE_KEY);
        setUser(null);
      })
      .finally(() => setBusy(false));
  }, []);

  useEffect(() => {
    const onScroll = () => setShowScrollTop(window.scrollY > 280);
    window.addEventListener('scroll', onScroll, { passive: true });
    return () => window.removeEventListener('scroll', onScroll);
  }, []);

  useEffect(() => {
    if (!user) return;
    const trimmed = query.trim();
    if (!trimmed) {
      setSearchResults([]);
      setSearching(false);
      return;
    }
    setSearching(true);
    const timer = setTimeout(
      () =>
        call(`/api/movies?q=${encodeURIComponent(trimmed)}&limit=48`)
          .then((result) => setSearchResults(result.items || []))
          .catch((err) => setNotice(err.message))
          .finally(() => setSearching(false)),
      180
    );
    return () => clearTimeout(timer);
  }, [query, user]);

  useEffect(() => {
    if (page !== 'onboarding' || !user) return;
    loadOnboarding(user.user_id, likedGenres, excludedGenres).catch((err) => setNotice(err.message));
  }, [page, user]);

  useEffect(() => {
    if (!user) return;
    if (page === 'streaming' || page === 'home') {
      loadStreaming();
    }
    if (page !== 'streaming' || !autoRefresh) return;
    const id = setInterval(loadStreaming, 3000);
    return () => clearInterval(id);
  }, [page, user, autoRefresh, loadStreaming]);

  const rate = async (movieId, rating) => {
    await call(`/api/users/${user.user_id}/ratings/${movieId}`, {
      method: 'POST',
      body: JSON.stringify({ rating }),
    });
    const recs = await refresh(user);
    if (recs.source === 'als_folding_in' && recs.meta) {
      setNotice(
        `Đã chấm ${Number(rating).toFixed(1)}★ — ALS Folding-in cập nhật gợi ý trong ${recs.meta.total_ms.toFixed(2)} ms.`
      );
    } else {
      setNotice(`Đã lưu đánh giá ${Number(rating).toFixed(1)}★.`);
    }
    if (query.trim()) {
      const res = await call(`/api/movies?q=${encodeURIComponent(query.trim())}&limit=48`);
      setSearchResults(res.items || []);
    }
    if (page === 'onboarding') {
      await loadOnboarding(user.user_id, likedGenres, excludedGenres);
    }
  };

  const toggleExcludedHome = async (genreName) => {
    const next = excludedGenres.includes(genreName)
      ? excludedGenres.filter((x) => x !== genreName)
      : [...excludedGenres, genreName];
    setExcludedGenres(next);
    await call(`/api/users/${user.user_id}/preferences`, {
      method: 'POST',
      body: JSON.stringify({ liked_genres: likedGenres, excluded_genres: next }),
    });
    await refresh(user);
  };

  const toggleLiked = (g) => {
    setExcludedGenres((prev) => prev.filter((x) => x !== g));
    setLikedGenres((prev) => (prev.includes(g) ? prev.filter((x) => x !== g) : [...prev, g]));
  };

  const toggleExcluded = (g) => {
    setLikedGenres((prev) => prev.filter((x) => x !== g));
    setExcludedGenres((prev) => (prev.includes(g) ? prev.filter((x) => x !== g) : [...prev, g]));
  };

  if (!user) {
    return (
      <AuthScreen
        onAuth={async (profile) => {
          setBusy(true);
          try {
            const gRes = await call('/api/genres').catch(() => ({ items: [] }));
            setGenres(gRes.items || []);
            authenticate(profile, profile.is_new ? 'onboarding' : 'home');
            await Promise.all([refresh(profile), loadStreaming()]);
          } finally {
            setBusy(false);
          }
        }}
      />
    );
  }

  const signout = () => {
    localStorage.removeItem(STORAGE_KEY);
    setUser(null);
    setNotice('');
    setShowFilterDrawer(false);
    setPage('home');
  };

  const engineBadge = (() => {
    if (source === 'als_folding_in' && meta) {
      return `ALS Folding-in • ${Number(meta.solve_ms || 0).toFixed(2)} ms`;
    }
    if (source === 'spark_als') return 'Spark ALS';
    return 'Phổ biến';
  })();

  const navItems = [
    ['home', '⌂', 'Trang chủ'],
    ...(user.is_new ? [['onboarding', '✦', 'Khởi tạo gu phim']] : []),
    ['streaming', '⚡', 'Xu hướng'],
    ['history', '◷', 'Đã xem'],
  ];

  const pageTitle = query.trim()
    ? 'Tìm kiếm phim'
    : navItems.find(([key]) => key === page)?.[2] || 'Trang chủ';
  const featured = items[0] || null;
  const trendingList = streamData?.top_movies || [];
  const ratedById = new Map(history.map((h) => [h.movie_id, h.user_rating]));
  const withUserRating = (m) => ({
    ...m,
    user_rating: m.user_rating ?? ratedById.get(m.movie_id) ?? null,
  });

  const historyGenreCounts = history.reduce((acc, m) => {
    String(m.genres || '')
      .split(/[,|]/)
      .map((g) => g.trim())
      .filter((g) => g && g !== '(no genres listed)')
      .forEach((g) => {
        acc[g] = (acc[g] || 0) + 1;
      });
    return acc;
  }, {});
  const historyGenres = Object.entries(historyGenreCounts).sort((a, b) => b[1] - a[1]);

  const filteredHistory = [...history]
    .filter((m) => {
      if (historyGenre === 'all') return true;
      return String(m.genres || '')
        .split(/[,|]/)
        .map((g) => g.trim())
        .includes(historyGenre);
    })
    .sort((a, b) => {
      if (historySort === 'high') {
        return (b.user_rating || 0) - (a.user_rating || 0) || (b.rated_at || 0) - (a.rated_at || 0);
      }
      if (historySort === 'low') {
        return (a.user_rating || 0) - (b.user_rating || 0) || (b.rated_at || 0) - (a.rated_at || 0);
      }
      return (b.rated_at || 0) - (a.rated_at || 0);
    });

  return (
    <div className="app-shell">
      <aside className="sidebar">
        <div className="sidebar-brand">
          <div className="brand">
            <span className="brand-mark">P</span>
            PHIMMOI
          </div>
        </div>

        <nav>
          {navItems.map(([key, icon, label]) => (
            <button
              key={key}
              className={`nav-btn ${!query.trim() && page === key ? 'active' : ''}`}
              onClick={() => {
                setPage(key);
                setQuery('');
                setNotice('');
                window.scrollTo({ top: 0, behavior: 'smooth' });
                if (key === 'home' && user) refresh(user);
              }}
            >
              <span className="nav-icon">{icon}</span>
              {label}
            </button>
          ))}
        </nav>

        <div className="side-profile">
          <div
            className="side-avatar"
            style={{ background: 'linear-gradient(135deg, #e50914, #831010)' }}
          >
            {user.display_name[0].toUpperCase()}
          </div>
          <div className="side-meta">
            <b>{user.display_name}</b>
            <small>ID #{user.user_id}</small>
          </div>
          <button className="logout-btn" onClick={signout} title="Đổi hồ sơ">
            Đổi
          </button>
        </div>
      </aside>

      <main className="main-area">
        <header className="topbar">
          <span className="topbar-title">{pageTitle}</span>
          <div className="topbar-right">
            <div className="topbar-search">
              <span style={{ color: '#888', fontSize: 14 }}>⌕</span>
              <input
                value={query}
                onChange={(e) => setQuery(e.target.value)}
                placeholder="Tìm tên phim hoặc thể loại..."
              />
              {query && (
                <button className="search-clear" onClick={() => setQuery('')} title="Xóa tìm kiếm">
                  ×
                </button>
              )}
            </div>
            <div className="topbar-badges">
              <span className="pill pill-red">{engineBadge}</span>
              {excludedGenres.length > 0 && (
                <span className="pill">Ẩn: {excludedGenres.join(', ')}</span>
              )}
            </div>
          </div>
        </header>

        <div className="content">
          {notice && (
            <div className="toast">
              <span>{notice}</span>
              <button onClick={() => setNotice('')}>×</button>
            </div>
          )}

          {busy ? (
            <div className="loading-state">Đang tải dữ liệu phim…</div>
          ) : query.trim() ? (
            <>
              <div className="row-header" style={{ marginTop: 0 }}>
                <div className="row-header-left">
                  <h2>Kết quả cho “{query.trim()}”</h2>
                  {!searching && <span className="pill">{searchResults.length} phim</span>}
                </div>
                <button className="btn-glass" style={{ padding: '6px 12px', fontSize: 12 }} onClick={() => setQuery('')}>
                  × Đóng tìm kiếm
                </button>
              </div>
              {searching ? (
                <div className="loading-state">Đang tìm phim…</div>
              ) : searchResults.length ? (
                <div className="grid-cards">
                  {searchResults.map((m) => (
                    <MovieCard
                      key={m.movie_id}
                      movie={withUserRating(m)}
                      onSelect={setSelectedMovie}
                      onQuickRate={rate}
                    />
                  ))}
                </div>
              ) : (
                <div className="empty-box">Không tìm thấy phim phù hợp với từ khóa này.</div>
              )}
            </>
          ) : (
            <>
              {page === 'home' && (
                <>
                  {featured && (
                    <section className="billboard">
                      {featured.poster_url && (
                        <div
                          className="billboard-bg"
                          style={{ backgroundImage: `url(${featured.poster_url})` }}
                        />
                      )}
                      <div className="billboard-vignette" />
                      <div className="billboard-inner">
                        <div className="billboard-kicker">
                          <span className="pill pill-red">ĐỀ XUẤT #1 CHO BẠN</span>
                          <span className="pill">{engineBadge}</span>
                        </div>
                        <h1>{featured.title}</h1>
                        <div className="billboard-meta">
                          {featured.score > 0 && (
                            <span className="match-badge">
                              {Math.min(99, Math.max(60, Math.round((featured.score / 5) * 100)))}% Phù hợp (★{' '}
                              {Number(featured.score).toFixed(2)})
                            </span>
                          )}
                          {featured.year && <span>{featured.year}</span>}
                          <span>{featured.genres}</span>
                        </div>
                        <div className="billboard-actions">
                          <button className="btn-red" onClick={() => setSelectedMovie(featured)}>
                            ★ Đánh giá &amp; Chi tiết
                          </button>
                          <button className="btn-glass" onClick={() => setPage('streaming')}>
                            ⚡ Top Xu hướng
                          </button>
                        </div>
                      </div>
                    </section>
                  )}

                  <div className="row-header">
                    <div className="row-header-left">
                      <h2>Dành riêng cho bạn</h2>
                      <span className="pill">{engineBadge}</span>
                    </div>
                    <div className="row-actions">
                      <button
                        className="btn-glass"
                        style={{ padding: '6px 12px', fontSize: 12 }}
                        onClick={() => setShowFilterDrawer((v) => !v)}
                      >
                        Lọc thể loại {excludedGenres.length ? `(${excludedGenres.length})` : ''}
                      </button>
                    </div>
                  </div>

                  {showFilterDrawer && (
                    <div className="filter-drawer">
                      <div className="filter-head">
                        <b>Ẩn các thể loại bạn không muốn xem:</b>
                        {excludedGenres.length > 0 && (
                          <button
                            className="btn-link"
                            onClick={async () => {
                              setExcludedGenres([]);
                              await call(`/api/users/${user.user_id}/preferences`, {
                                method: 'POST',
                                body: JSON.stringify({ liked_genres: likedGenres, excluded_genres: [] }),
                              });
                              await refresh(user);
                            }}
                          >
                            Bỏ lọc tất cả
                          </button>
                        )}
                      </div>
                      <div className="chip-list">
                        {genres.map((g) => (
                          <button
                            key={g.genre}
                            className={`chip ${excludedGenres.includes(g.genre) ? 'excl' : ''}`}
                            onClick={() => toggleExcludedHome(g.genre)}
                          >
                            {excludedGenres.includes(g.genre) ? '× Ẩn: ' : ''}
                            {g.genre}
                          </button>
                        ))}
                      </div>
                    </div>
                  )}

                  {items.length ? (
                    <div className="rail">
                      {items.map((m) => (
                        <MovieCard
                          key={m.movie_id}
                          movie={m}
                          onSelect={setSelectedMovie}
                          onQuickRate={rate}
                        />
                      ))}
                    </div>
                  ) : (
                    <div className="empty-box">Chưa có phim phù hợp với bộ lọc hiện tại.</div>
                  )}

                  {trendingList.length > 0 && (
                    <>
                      <div className="row-header">
                        <div className="row-header-left">
                          <h2>Top 10 Xu hướng hôm nay</h2>
                          <span className="pill pill-red">Streaming</span>
                        </div>
                        <button className="btn-link" onClick={() => setPage('streaming')}>
                          Giám sát luồng →
                        </button>
                      </div>
                      <div className="top10-rail">
                        {trendingList.slice(0, 10).map((m) => (
                          <div
                            key={m.movie_id}
                            className="top10-item"
                            onClick={() =>
                              setSelectedMovie({
                                ...m,
                                score: m.avg_rating,
                                average_rating: m.avg_rating,
                                rating_count: m.rating_count,
                              })
                            }
                          >
                            <span className="top10-num">{m.rank}</span>
                            <MovieCard
                              movie={{
                                ...m,
                                score: m.avg_rating,
                              }}
                              onSelect={(item) =>
                                setSelectedMovie({
                                  ...item,
                                  average_rating: m.avg_rating,
                                  rating_count: m.rating_count,
                                })
                              }
                            />
                          </div>
                        ))}
                      </div>
                    </>
                  )}

                  <div className="row-header">
                    <h2>Đã xem &amp; Đánh giá gần đây</h2>
                    <button className="btn-link" onClick={() => setPage('history')}>
                      Xem tất cả ({history.length}) →
                    </button>
                  </div>
                  {history.length ? (
                    <div className="rail">
                      {history.slice(0, 10).map((m) => (
                        <MovieCard
                          key={m.movie_id}
                          movie={m}
                          onSelect={setSelectedMovie}
                          onQuickRate={rate}
                        />
                      ))}
                    </div>
                  ) : (
                    <div className="empty-box">
                      Chưa có phim nào được chấm điểm.{' '}
                      {user.is_new && (
                        <button className="btn-link" style={{ color: '#e50914' }} onClick={() => setPage('onboarding')}>
                          Khởi tạo gu phim ngay →
                        </button>
                      )}
                    </div>
                  )}
                </>
              )}

              {page === 'onboarding' && user.is_new && (
                <>
                  <div className="row-header" style={{ marginTop: 0 }}>
                    <div>
                      <h2>Khởi tạo gu phim của bạn</h2>
                      <p style={{ margin: '4px 0 0', fontSize: 13, color: '#b3b3b3' }}>
                        Chọn thể loại yêu thích và chấm nhanh 1–3 bộ phim để kích hoạt gợi ý ALS Folding-in.
                      </p>
                    </div>
                    <button
                      className="btn-red"
                      onClick={async () => {
                        await refresh(user);
                        setPage('home');
                      }}
                    >
                      Xem gợi ý của tôi ({history.length}) →
                    </button>
                  </div>

                  <div className="panel-box">
                    <div className="panel-row">
                      <small>Thể loại yêu thích ({likedGenres.length})</small>
                      <div className="chip-list">
                        {genres.map((g) => (
                          <button
                            key={`like-${g.genre}`}
                            className={`chip ${likedGenres.includes(g.genre) ? 'like' : ''}`}
                            onClick={() => toggleLiked(g.genre)}
                          >
                            {likedGenres.includes(g.genre) ? '✓ ' : '+ '}
                            {g.genre}
                          </button>
                        ))}
                      </div>
                    </div>

                    <div className="panel-row">
                      <small>Thể loại muốn ẩn ({excludedGenres.length})</small>
                      <div className="chip-list">
                        {genres.map((g) => (
                          <button
                            key={`excl-${g.genre}`}
                            className={`chip ${excludedGenres.includes(g.genre) ? 'excl' : ''}`}
                            onClick={() => toggleExcluded(g.genre)}
                          >
                            {excludedGenres.includes(g.genre) ? '× ' : ''}
                            {g.genre}
                          </button>
                        ))}
                      </div>
                    </div>

                    <div>
                      <button
                        className="btn-glass"
                        onClick={async () => {
                          await loadOnboarding(user.user_id, likedGenres, excludedGenres);
                          await refresh(user);
                          setNotice('Đã cập nhật danh sách phim mẫu theo sở thích mới.');
                        }}
                      >
                        Cập nhật 8 phim mẫu
                      </button>
                    </div>
                  </div>

                  <div className="grid-cards">
                    {onboardingMovies.map((m) => (
                      <MovieCard
                        key={m.movie_id}
                        movie={m}
                        quickOnboarding
                        onSelect={setSelectedMovie}
                        onQuickRate={rate}
                      />
                    ))}
                  </div>
                </>
              )}

              {page === 'streaming' && (
                <>
                  <div className="stream-bar">
                    <div className="stream-stats">
                      <span>
                        <i className="live-dot" />
                        <b>Spark Structured Streaming</b>
                      </span>
                      {streamData?.current_window && (
                        <>
                          <span>
                            Batch <b>#{streamData.batch_id}</b> ({streamData.processing_ms} ms)
                          </span>
                          <span>
                            <b>{Number(streamData.current_window.total_events || 0).toLocaleString('vi-VN')}</b> lượt /{' '}
                            {streamData.current_window.active_movies} phim
                          </span>
                          <span>Window 10p / Slide 2p • Watermark 10p</span>
                        </>
                      )}
                    </div>
                    <div className="stream-actions">
                      <button
                        className="btn-glass"
                        style={{ padding: '7px 12px', fontSize: 12 }}
                        onClick={() => setAutoRefresh((v) => !v)}
                      >
                        Tự động 3s: {autoRefresh ? 'BẬT' : 'TẮT'}
                      </button>
                      <button
                        className="btn-red"
                        style={{ padding: '7px 14px', fontSize: 12 }}
                        onClick={loadStreaming}
                      >
                        Làm mới
                      </button>
                    </div>
                  </div>

                  {trendingList.length > 0 ? (
                    <>
                      <div className="row-header" style={{ marginTop: 0 }}>
                        <h2>Top 10 Phim Thịnh hành Thời gian thực</h2>
                        {streamData?.updated_at && (
                          <span style={{ fontSize: 12, color: '#888' }}>Cập nhật: {streamData.updated_at}</span>
                        )}
                      </div>

                      <div className="top10-rail" style={{ marginBottom: 24 }}>
                        {trendingList.slice(0, 10).map((m) => (
                          <div
                            key={m.movie_id}
                            className="top10-item"
                            onClick={() =>
                              setSelectedMovie({
                                ...m,
                                score: m.avg_rating,
                                average_rating: m.avg_rating,
                                rating_count: m.rating_count,
                              })
                            }
                          >
                            <span className="top10-num">{m.rank}</span>
                            <MovieCard
                              movie={{
                                ...m,
                                score: m.avg_rating,
                              }}
                              onSelect={(item) =>
                                setSelectedMovie({
                                  ...item,
                                  average_rating: m.avg_rating,
                                  rating_count: m.rating_count,
                                })
                              }
                            />
                          </div>
                        ))}
                      </div>

                      {streamData?.batch_history?.length > 0 && (
                        <>
                          <div className="row-header">
                            <h2>Nhật ký Micro-batch gần nhất</h2>
                          </div>
                          <div className="batch-log">
                            {[...streamData.batch_history].reverse().slice(0, 6).map((b) => (
                              <div key={`${b.batch_id}-${b.processed_at}`} className="batch-row">
                                <b>
                                  Batch #{b.batch_id} • {b.top_movie}
                                </b>
                                <span>
                                  {b.events_in_window} lượt • {b.processing_ms} ms • {b.processed_at}
                                </span>
                              </div>
                            ))}
                          </div>
                        </>
                      )}
                    </>
                  ) : (
                    <div className="empty-box">
                      {streamData?.hint || 'Chưa có dữ liệu luồng. Chạy data_producer.py và trending_stream_job.py để xem.'}
                    </div>
                  )}
                </>
              )}

              {page === 'history' && (
                <>
                  <div className="stat-strip">
                    <div className="stat-box">
                      <b>{filteredHistory.length}</b>
                      <small>
                        {historyGenre === 'all' ? 'Tổng phim đã đánh giá' : `Phim thuộc thể loại ${historyGenre}`}
                      </small>
                    </div>
                    <div className="stat-box">
                      <b>
                        {filteredHistory.length
                          ? (
                              filteredHistory.reduce((s, m) => s + m.user_rating, 0) / filteredHistory.length
                            ).toFixed(2)
                          : '—'}
                      </b>
                      <small>Điểm trung bình</small>
                    </div>
                  </div>

                  {history.length > 0 && (
                    <div className="history-toolbar">
                      <div className="sort-group">
                        <span style={{ fontSize: 12, color: '#b3b3b3', fontWeight: 600 }}>Sắp xếp:</span>
                        {[
                          ['recent', 'Gần đây'],
                          ['high', 'Đánh giá cao'],
                          ['low', 'Đánh giá thấp'],
                        ].map(([key, label]) => (
                          <button
                            key={key}
                            className={`chip ${historySort === key ? 'like' : ''}`}
                            onClick={() => setHistorySort(key)}
                          >
                            {label}
                          </button>
                        ))}
                      </div>

                      <div className="sort-group">
                        <span style={{ fontSize: 12, color: '#b3b3b3', fontWeight: 600 }}>Thể loại:</span>
                        <select
                          className="genre-select"
                          value={historyGenre}
                          onChange={(e) => setHistoryGenre(e.target.value)}
                        >
                          <option value="all">Tất cả thể loại ({history.length})</option>
                          {historyGenres.map(([g, cnt]) => (
                            <option key={g} value={g}>
                              {g} ({cnt})
                            </option>
                          ))}
                        </select>
                        {(historySort !== 'recent' || historyGenre !== 'all') && (
                          <button
                            className="btn-link"
                            onClick={() => {
                              setHistorySort('recent');
                              setHistoryGenre('all');
                            }}
                          >
                            Đặt lại
                          </button>
                        )}
                      </div>
                    </div>
                  )}

                  {filteredHistory.length ? (
                    <div className="grid-cards">
                      {filteredHistory.map((m) => (
                        <MovieCard
                          key={m.movie_id}
                          movie={m}
                          onSelect={setSelectedMovie}
                          onQuickRate={rate}
                        />
                      ))}
                    </div>
                  ) : (
                    <div className="empty-box">
                      {history.length ? 'Không có phim nào thuộc thể loại đã chọn.' : 'Bạn chưa đánh giá bộ phim nào.'}
                    </div>
                  )}
                </>
              )}
            </>
          )}
        </div>
      </main>

      {showScrollTop && (
        <button
          className="scroll-top-btn"
          onClick={() => window.scrollTo({ top: 0, behavior: 'smooth' })}
          title="Cuộn lên đầu trang"
        >
          ↑ Lên đầu
        </button>
      )}

      {selectedMovie && (
        <MovieDetailModal
          key={`${selectedMovie.movie_id}-${selectedMovie._startEdit ? 'edit' : 'view'}`}
          movie={selectedMovie}
          onClose={() => setSelectedMovie(null)}
          onRate={rate}
        />
      )}
    </div>
  );
}
