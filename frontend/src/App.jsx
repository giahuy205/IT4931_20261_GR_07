import { useCallback, useEffect, useRef, useState } from 'react';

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

function PosterArtwork({ movie, badgeTop, badgeUser, eager = false }) {
  const [imgFailed, setImgFailed] = useState(false);
  useEffect(() => {
    setImgFailed(false);
  }, [movie.poster_url, movie.movie_id]);
  const showImg = Boolean(movie.poster_url) && !imgFailed;

  return (
    <>
      {showImg ? (
        <img
          className="poster-img"
          src={movie.poster_url}
          alt={movie.title}
          loading={eager ? 'eager' : 'lazy'}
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

function MovieRail({ children, variant = 'rail', depsKey = '' }) {
  const scrollerRef = useRef(null);
  const [canLeft, setCanLeft] = useState(false);
  const [canRight, setCanRight] = useState(false);

  const syncButtons = useCallback(() => {
    const el = scrollerRef.current;
    if (!el) return;
    setCanLeft(el.scrollLeft > 12);
    setCanRight(el.scrollLeft + el.clientWidth < el.scrollWidth - 12);
  }, []);

  useEffect(() => {
    syncButtons();
    const timer = setTimeout(syncButtons, 140);
    window.addEventListener('resize', syncButtons);
    return () => {
      clearTimeout(timer);
      window.removeEventListener('resize', syncButtons);
    };
  }, [syncButtons, depsKey]);

  const scrollRow = (direction) => {
    const el = scrollerRef.current;
    if (!el) return;
    const step = Math.max(380, Math.round(el.clientWidth * 0.8));
    el.scrollBy({ left: direction * step, behavior: 'smooth' });
  };

  return (
    <div className="rail-wrap">
      {canLeft && (
        <button
          type="button"
          className="rail-arrow left"
          onClick={() => scrollRow(-1)}
          aria-label="Cuộn sang trái"
          title="Cuộn sang trái"
        >
          ‹
        </button>
      )}
      <div ref={scrollerRef} className={variant} onScroll={syncButtons}>
        {children}
      </div>
      {canRight && (
        <button
          type="button"
          className="rail-arrow right"
          onClick={() => scrollRow(1)}
          aria-label="Cuộn sang phải"
          title="Cuộn sang phải"
        >
          ›
        </button>
      )}
    </div>
  );
}

function OnboardingStarBar({ currentRating = 0, onRate, onSkip }) {
  const [hoverStar, setHoverStar] = useState(0);
  const activeVal = hoverStar > 0 ? hoverStar : Number(currentRating || 0);
  return (
    <div className="quick-rate-row" onClick={(e) => e.stopPropagation()}>
      <div
        className="onb-stars"
        onMouseLeave={() => setHoverStar(0)}
        role="group"
        aria-label="Đánh giá từ 1 đến 5 sao"
      >
        {[1, 2, 3, 4, 5].map((star) => (
          <button
            key={star}
            type="button"
            className={`onb-star-btn ${activeVal >= star ? 'lit' : ''}`}
            onMouseEnter={() => setHoverStar(star)}
            onClick={() => onRate(star)}
            title={`Chấm ${star} sao`}
          >
            ★
          </button>
        ))}
      </div>
      {onSkip && (
        <button
          type="button"
          className="onb-skip-btn"
          onClick={onSkip}
          title="Ẩn phim này khỏi danh sách mẫu"
        >
          Ẩn
        </button>
      )}
    </div>
  );
}

function MovieCard({ movie, onSelect, onQuickRate, onSkip, quickOnboarding = false }) {
  const [hoverStar, setHoverStar] = useState(0);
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
                <div
                  className="star-strip"
                  title="Chấm nhanh"
                  onMouseLeave={() => setHoverStar(0)}
                >
                  {[1, 2, 3, 4, 5].map((star) => (
                    <button
                      key={star}
                      className={`star-mini ${hoverStar >= star ? 'lit' : ''}`}
                      onMouseEnter={() => setHoverStar(star)}
                      onClick={() => onQuickRate(movie.movie_id, star)}
                      title={`Chấm ${star}.0 sao`}
                    >
                      ★
                    </button>
                  ))}
                </div>
                <button
                  className="btn-link"
                  style={{ color: '#fff', fontSize: 11, whiteSpace: 'nowrap', flexShrink: 0 }}
                  onClick={() => onSelect(movie)}
                >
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
          <OnboardingStarBar
            currentRating={movie.user_rating || 0}
            onRate={(star) => onQuickRate(movie.movie_id, star)}
            onSkip={onSkip ? () => onSkip(movie.movie_id) : null}
          />
        )}
      </div>
    </article>
  );
}

function buildHeroSummary(movie, source, meta) {
  if (!movie) return '';
  const genreText = movie.genres ? `thuộc thể loại ${movie.genres}` : 'được tuyển chọn nổi bật';
  const yearText = movie.year ? ` (${movie.year})` : '';
  const communityText =
    movie.average_rating > 0
      ? movie.rating_count > 0
        ? ` — đạt ★ ${Number(movie.average_rating).toFixed(2)} từ ${Number(movie.rating_count).toLocaleString('vi-VN')} lượt đánh giá`
        : ` — đạt ★ ${Number(movie.average_rating).toFixed(2)} từ cộng đồng`
      : '';

  if (source === 'als_folding_in') {
    const ms = Number(meta?.solve_ms || 0).toFixed(2);
    return `Phim ${genreText}${yearText}, được ALS Folding-in suy luận tức thì (${ms} ms) theo gu đánh giá mới nhất của bạn${communityText}.`;
  }
  if (source === 'spark_als') {
    return `Phim ${genreText}${yearText}, được Apache Spark MLlib ALS xếp hạng #1 dành riêng cho hồ sơ xem của bạn${communityText}.`;
  }
  return `Phim ${genreText}${yearText}, nổi bật trong nhóm tác phẩm được cộng đồng MovieLens yêu thích nhất${communityText}.`;
}

function isStreamLive(updatedAt) {
  if (!updatedAt || typeof updatedAt !== 'string') return false;
  const iso = updatedAt.trim().replace(' ', 'T').replace(/\s*UTC$/, 'Z');
  const ts = Date.parse(iso);
  if (Number.isNaN(ts)) return false;
  return Date.now() - ts <= 120000;
}

function formatVietnamTime(utcStr) {
  if (!utcStr || typeof utcStr !== 'string') return '';
  const clean = utcStr.trim().replace(/\s*UTC$/i, '').trim();
  const base = /^\d{4}-\d{2}-\d{2}T/.test(clean) ? clean : clean.replace(' ', 'T');
  const iso = base.endsWith('Z') ? base : `${base}Z`;
  const ts = Date.parse(iso);
  if (Number.isNaN(ts)) return utcStr.trim();
  return (
    new Intl.DateTimeFormat('vi-VN', {
      timeZone: 'Asia/Ho_Chi_Minh',
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      hour12: false,
    }).format(new Date(ts)) + ' (GMT+7)'
  );
}

function smoothScrollToTop(duration = 420) {
  const startY = window.scrollY || document.documentElement.scrollTop || 0;
  if (startY <= 0) return;
  const startTime = performance.now();
  function step(now) {
    const elapsed = now - startTime;
    const progress = Math.min(1, elapsed / duration);
    const eased = 1 - Math.pow(1 - progress, 3);
    window.scrollTo(0, Math.round(startY * (1 - eased)));
    if (progress < 1) {
      requestAnimationFrame(step);
    }
  }
  requestAnimationFrame(step);
}

function buildModalReason(movie, engineSource) {
  if (!movie) return '';
  if (movie._sourceType === 'trending') {
    return `Đang xếp hạng #${movie.trendingRank || '?'} trong cửa sổ trượt 10 phút từ Apache Spark Structured Streaming.`;
  }
  if (movie._sourceType === 'similar') {
    if (movie.similarity) {
      return `Độ tương đồng vector ALS đạt ${Math.round(movie.similarity * 100)}% trên không gian đặc trưng phim (itemFactors).`;
    }
    return 'Phim có thể loại và điểm cộng đồng tương đồng cao với tác phẩm bạn vừa xem.';
  }
  if (movie._sourceType === 'als') {
    return engineSource === 'als_folding_in'
      ? 'Được ALS Folding-in suy luận lại tức thì dựa trên các đánh giá mới nhất của bạn.'
      : engineSource === 'spark_als'
      ? 'Được Apache Spark MLlib ALS đề xuất cá nhân hóa theo lịch sử đánh giá của bạn.'
      : 'Phim nổi bật được cộng đồng MovieLens đánh giá cao nhất.';
  }
  return 'Thuộc danh mục MovieLens 25M với thống kê đánh giá thực tế từ cộng đồng.';
}

function MovieDetailModal({ movie, userId, engineSource, withUserRating, onClose, onRate, onSelectMovie }) {
  const [saving, setSaving] = useState(false);
  const [savedScore, setSavedScore] = useState(movie?.user_rating || null);
  const [isEditing, setIsEditing] = useState(!movie?.user_rating || Boolean(movie?._startEdit));
  const [similarMovies, setSimilarMovies] = useState([]);
  const [loadingSimilar, setLoadingSimilar] = useState(false);
  const [details, setDetails] = useState(null);
  const [loadingDetails, setLoadingDetails] = useState(false);
  const modalCardRef = useRef(null);

  useEffect(() => {
    const prevOverflow = document.body.style.overflow;
    document.body.style.overflow = 'hidden';
    const onKeyDown = (e) => {
      if (e.key === 'Escape') onClose();
    };
    window.addEventListener('keydown', onKeyDown);
    return () => {
      document.body.style.overflow = prevOverflow;
      window.removeEventListener('keydown', onKeyDown);
    };
  }, [onClose]);

  useEffect(() => {
    if (!movie?.movie_id) return;
    let cancelled = false;
    setLoadingSimilar(true);
    setLoadingDetails(true);
    setSimilarMovies([]);
    setDetails(null);
    modalCardRef.current?.scrollTo({ top: 0, behavior: 'smooth' });
    const qs = userId ? `?limit=6&user_id=${userId}` : '?limit=6';
    call(`/api/movies/${movie.movie_id}/similar${qs}`)
      .then((res) => {
        if (!cancelled) setSimilarMovies(res.items || []);
      })
      .catch(() => {
        if (!cancelled) setSimilarMovies([]);
      })
      .finally(() => {
        if (!cancelled) setLoadingSimilar(false);
      });
    call(`/api/movies/${movie.movie_id}/details`)
      .then((res) => {
        if (!cancelled) setDetails(res);
      })
      .catch(() => {
        if (!cancelled) setDetails(null);
      })
      .finally(() => {
        if (!cancelled) setLoadingDetails(false);
      });
    return () => {
      cancelled = true;
    };
  }, [movie?.movie_id, userId]);

  if (!movie) return null;

  const isAlsItem = movie._sourceType === 'als' && movie.score > 0;
  const matchPct = isAlsItem ? Math.min(99, Math.max(60, Math.round((movie.score / 5.0) * 100))) : null;
  const simPct = movie.similarity ? Math.round(movie.similarity * 100) : null;
  const genreTokens = String(movie.genres || '')
    .split(/[,|]/)
    .map((g) => g.trim())
    .filter((g) => g && g !== '(no genres listed)');

  async function handleRate(val) {
    setSaving(true);
    try {
      const ok = await onRate(movie.movie_id, val);
      if (ok !== false) {
        setSavedScore(val);
        setIsEditing(false);
      }
    } finally {
      setSaving(false);
    }
  }

  return (
    <div className="modal-backdrop" onClick={onClose}>
      <div
        ref={modalCardRef}
        className="modal-card"
        role="dialog"
        aria-modal="true"
        aria-label={movie.title}
        onClick={(e) => e.stopPropagation()}
      >
        <button className="modal-close" onClick={onClose} title="Đóng (Esc)">
          ×
        </button>

        <div className="modal-banner">
          {movie.poster_url && (
            <div className="modal-banner-bg" style={{ backgroundImage: `url(${movie.poster_url})` }} />
          )}
          <div className="modal-banner-grad" />

          <div className="modal-poster">
            <PosterArtwork movie={movie} eager />
          </div>

          <div className="modal-head">
            <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
              {movie._sourceType === 'trending' && (
                <span className="pill pill-red">Top #{movie.trendingRank || '?'} Xu hướng</span>
              )}
              {matchPct && <span className="pill pill-green">{matchPct}% Phù hợp</span>}
              {!matchPct && simPct && <span className="pill pill-green">{simPct}% Tương đồng</span>}
              {movie.year && <span className="pill">{movie.year}</span>}
              {details?.runtime && <span className="pill">⏱ {details.runtime}</span>}
              {details?.imdb_rating && <span className="pill pill-gold">IMDb {details.imdb_rating}</span>}
            </div>
            <h2>{movie.title}</h2>
            <div className="modal-genre-pills">
              {genreTokens.length ? (
                genreTokens.map((g) => (
                  <span key={g} className="pill">
                    {g}
                  </span>
                ))
              ) : (
                <span className="pill">Chưa phân loại</span>
              )}
            </div>
          </div>
        </div>

        <div className="modal-body">
          <p className="modal-reason">{buildModalReason(movie, engineSource)}</p>

          <div className="modal-synopsis-box">
            <div className="modal-synopsis-label">NỘI DUNG CHÍNH</div>
            {loadingDetails ? (
              <p className="modal-synopsis-text muted">Đang tải nội dung và thông tin phim…</p>
            ) : details?.description ? (
              <p className="modal-synopsis-text">{details.description}</p>
            ) : (
              <p className="modal-synopsis-text muted">
                Chưa có bản tóm tắt nội dung chi tiết cho phim này trong nguồn tra cứu công khai.
              </p>
            )}

            {(details?.director?.length > 0 || details?.cast?.length > 0) && (
              <div className="modal-credits">
                {details.director?.length > 0 && (
                  <span>
                    <b>Đạo diễn:</b> {details.director.join(', ')}
                  </span>
                )}
                {details.cast?.length > 0 && (
                  <span>
                    <b>Diễn viên:</b> {details.cast.join(', ')}
                  </span>
                )}
              </div>
            )}

            {details?.tags?.length > 0 && (
              <div className="modal-tags-row">
                <span className="modal-tags-label">Tag cộng đồng:</span>
                {details.tags.map((t) => (
                  <span key={t.tag} className="tag-chip" title={`${t.count} lượt gắn tag`}>
                    #{t.tag}
                  </span>
                ))}
              </div>
            )}
          </div>

          <div style={{ display: 'flex', gap: 16, flexWrap: 'wrap', fontSize: 13, color: '#d4d4d4' }}>
            {isAlsItem && (
              <span>
                Điểm dự đoán ALS: <b style={{ color: '#46d369' }}>{Number(movie.score).toFixed(2)}</b>
              </span>
            )}
            {movie.average_rating > 0 && (
              <span>
                {movie._sourceType === 'trending' ? 'Trung bình luồng:' : 'Trung bình cộng đồng:'}{' '}
                <b style={{ color: '#f5c518' }}>★ {Number(movie.average_rating).toFixed(2)}</b>{' '}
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
                  {savedScore ? 'CHỌN ĐÁNH GIÁ MỚI' : 'ĐÁNH GIÁ PHIM NÀY'}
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
                {saving && <span style={{ fontSize: 12, color: '#888' }}>Đang lưu...</span>}
              </div>
            </div>
          )}

          <div className="modal-similar-section">
            <div className="modal-similar-head">
              <h3>Phim tương tự bạn có thể thích</h3>
              <span className="pill">Tương đồng nội dung</span>
            </div>
            {loadingSimilar ? (
              <div className="modal-similar-loading">Đang tìm phim tương tự…</div>
            ) : similarMovies.length > 0 ? (
              <div className="similar-grid">
                {similarMovies.map((sim) => {
                  const enriched = withUserRating({ ...sim, _sourceType: 'similar' });
                  const simScorePct = sim.similarity ? Math.round(sim.similarity * 100) : null;
                  return (
                    <button
                      key={sim.movie_id}
                      type="button"
                      className="similar-card"
                      onClick={() => onSelectMovie(enriched)}
                    >
                      <div className="similar-poster">
                        <PosterArtwork
                          movie={enriched}
                          eager
                          badgeTop={simScorePct ? `${simScorePct}%` : enriched.average_rating ? `★ ${Number(enriched.average_rating).toFixed(1)}` : null}
                        />
                      </div>
                      <div className="similar-info">
                        <b>{sim.title}</b>
                        <small>
                          {sim.year ? `${sim.year} • ` : ''}
                          {sim.genres || 'MovieLens'}
                        </small>
                      </div>
                    </button>
                  );
                })}
              </div>
            ) : (
              <div className="modal-similar-loading">Chưa có dữ liệu phim tương tự cho mục này.</div>
            )}
          </div>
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
  const [isScrolled, setIsScrolled] = useState(false);
  const [searchOpen, setSearchOpen] = useState(false);
  const [profileMenuOpen, setProfileMenuOpen] = useState(false);

  const searchInputRef = useRef(null);
  const searchBoxRef = useRef(null);
  const profileMenuRef = useRef(null);

  const [genres, setGenres] = useState([]);
  const [likedGenres, setLikedGenres] = useState([]);
  const [excludedGenres, setExcludedGenres] = useState([]);
  const [onboardingMovies, setOnboardingMovies] = useState([]);
  const [skippedIds, setSkippedIds] = useState([]);
  const [showFilterDrawer, setShowFilterDrawer] = useState(false);

  const [streamData, setStreamData] = useState(null);
  const [homeRows, setHomeRows] = useState({ because_you_liked: null, genre_rows: [] });
  const [refreshSec, setRefreshSec] = useState(60);
  const [selectedMovie, setSelectedMovie] = useState(null);

  const authenticate = useCallback((profile, targetPage = 'home') => {
    setUser(profile);
    localStorage.setItem(STORAGE_KEY, JSON.stringify(profile));
    setPage(targetPage);
  }, []);

  const refresh = useCallback(async (profile) => {
    const [recs, hist, prefs, rowsRes] = await Promise.all([
      call(`/api/users/${profile.user_id}/recommendations?limit=16`),
      call(`/api/users/${profile.user_id}/history`),
      call(`/api/users/${profile.user_id}/preferences`),
      call(`/api/users/${profile.user_id}/home-rows?limit=14`).catch(() => ({
        because_you_liked: null,
        genre_rows: [],
      })),
    ]);
    setItems(recs.items || []);
    setSource(recs.source || '');
    setMeta(recs.meta || null);
    setHistory(hist.items || []);
    setLikedGenres(prefs.liked_genres || []);
    setExcludedGenres(prefs.excluded_genres || []);
    setHomeRows({
      because_you_liked: rowsRes?.because_you_liked || null,
      genre_rows: rowsRes?.genre_rows || [],
    });
    return recs;
  }, []);

  const loadOnboarding = useCallback(async (uid, liked, excluded, skipList = []) => {
    const res = await call(`/api/users/${uid}/onboarding/movies`, {
      method: 'POST',
      body: JSON.stringify({
        liked_genres: liked,
        excluded_genres: excluded,
        exclude_movie_ids: skipList,
        limit: 18,
      }),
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
    const onScroll = () => {
      setShowScrollTop(window.scrollY > 280);
      setIsScrolled(window.scrollY > 20);
    };
    onScroll();
    window.addEventListener('scroll', onScroll, { passive: true });
    return () => window.removeEventListener('scroll', onScroll);
  }, []);

  useEffect(() => {
    if (searchOpen) {
      searchInputRef.current?.focus();
    }
  }, [searchOpen]);

  useEffect(() => {
    const onPointerDown = (e) => {
      if (profileMenuRef.current && !profileMenuRef.current.contains(e.target)) {
        setProfileMenuOpen(false);
      }
      if (searchBoxRef.current && !searchBoxRef.current.contains(e.target) && !query.trim()) {
        setSearchOpen(false);
      }
    };
    const onKeyDown = (e) => {
      if (e.key === 'Escape') {
        setProfileMenuOpen(false);
        if (!query.trim()) setSearchOpen(false);
      }
    };
    document.addEventListener('mousedown', onPointerDown);
    document.addEventListener('keydown', onKeyDown);
    return () => {
      document.removeEventListener('mousedown', onPointerDown);
      document.removeEventListener('keydown', onKeyDown);
    };
  }, [query]);

  useEffect(() => {
    if (!user) return;
    const trimmed = query.trim();
    if (!trimmed) {
      setSearchResults([]);
      setSearching(false);
      return;
    }
    const controller = new AbortController();
    setSearching(true);
    const timer = setTimeout(async () => {
      try {
        const result = await call(
          `/api/movies?q=${encodeURIComponent(trimmed)}&limit=48`,
          { signal: controller.signal }
        );
        const list = result.items || [];
        if (controller.signal.aborted) return;
        setSearchResults(list);
        setSearching(false);

        const missingIds = list
          .filter((m) => !m.poster_url)
          .slice(0, 24)
          .map((m) => m.movie_id);
        if (missingIds.length > 0) {
          const posterRes = await call(`/api/posters?ids=${missingIds.join(',')}`, {
            signal: controller.signal,
          });
          const posters = posterRes?.posters || {};
          if (!controller.signal.aborted && Object.keys(posters).length > 0) {
            setSearchResults((prev) =>
              prev.map((m) => (posters[m.movie_id] ? { ...m, poster_url: posters[m.movie_id] } : m))
            );
          }
        }
      } catch (err) {
        if (err?.name === 'AbortError') return;
        setNotice(err?.message || 'Không tìm được phim.');
        setSearching(false);
      }
    }, 120);
    return () => {
      clearTimeout(timer);
      controller.abort();
    };
  }, [query, user]);

  useEffect(() => {
    if (page !== 'onboarding' || !user) return;
    loadOnboarding(user.user_id, likedGenres, excludedGenres, skippedIds).catch((err) => setNotice(err.message));
  }, [page, user]);

  useEffect(() => {
    if (!user) return;
    if (page === 'streaming' || page === 'home') {
      loadStreaming();
    }
    if (page !== 'streaming' || refreshSec <= 0) return;
    const id = setInterval(loadStreaming, refreshSec * 1000);
    return () => clearInterval(id);
  }, [page, user, refreshSec, loadStreaming]);

  useEffect(() => {
    if (!notice) return;
    const timer = setTimeout(() => setNotice(''), 4500);
    return () => clearTimeout(timer);
  }, [notice]);

  const rate = async (movieId, rating) => {
    try {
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
      return true;
    } catch (err) {
      setNotice(err?.message || 'Không lưu được đánh giá.');
      return false;
    }
  };

  const toggleExcludedHome = async (genreName) => {
    const prev = excludedGenres;
    const next = prev.includes(genreName) ? prev.filter((x) => x !== genreName) : [...prev, genreName];
    setExcludedGenres(next);
    try {
      await call(`/api/users/${user.user_id}/preferences`, {
        method: 'POST',
        body: JSON.stringify({ liked_genres: likedGenres, excluded_genres: next }),
      });
      await refresh(user);
    } catch (err) {
      setExcludedGenres(prev);
      setNotice(err?.message || 'Không cập nhật được bộ lọc thể loại.');
    }
  };

  const toggleLiked = (g) => {
    setExcludedGenres((prev) => prev.filter((x) => x !== g));
    setLikedGenres((prev) => (prev.includes(g) ? prev.filter((x) => x !== g) : [...prev, g]));
  };

  const toggleExcluded = (g) => {
    if (likedGenres.includes(g)) return;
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
    setSkippedIds([]);
    setShowFilterDrawer(false);
    setProfileMenuOpen(false);
    setSearchOpen(false);
    setQuery('');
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

  const featured = items[0] ? { ...items[0], _sourceType: 'als' } : null;
  const trendingList = streamData?.top_movies || [];
  const streamIsLive = isStreamLive(streamData?.updated_at);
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

  const goToPage = (key) => {
    setPage(key);
    setQuery('');
    setSearchOpen(false);
    setNotice('');
    setProfileMenuOpen(false);
    smoothScrollToTop(320);
    if (key === 'home' && user) refresh(user);
  };

  const hasHeroBleed = !busy && !query.trim() && page === 'home' && Boolean(featured);

  return (
    <div className="app-shell">
      <header className={`top-navbar ${isScrolled || !hasHeroBleed ? 'scrolled' : ''}`}>
        <div className="nav-left">
          <button type="button" className="brand-btn" onClick={() => goToPage('home')} title="Về trang chủ">
            <span className="brand">
              <span className="brand-mark">P</span>
              PHIMMOI
            </span>
          </button>

          <nav className="top-nav-links" aria-label="Điều hướng chính">
            {navItems.map(([key, icon, label]) => (
              <button
                key={key}
                type="button"
                className={`top-nav-link ${!query.trim() && page === key ? 'active' : ''}`}
                onClick={() => goToPage(key)}
              >
                <span className="top-nav-icon" aria-hidden="true">{icon}</span>
                <span>{label}</span>
              </button>
            ))}
          </nav>
        </div>

        <div className="nav-right">
          <div
            ref={searchBoxRef}
            className={`nav-search ${searchOpen || query.trim() ? 'open' : ''}`}
          >
            <button
              type="button"
              className="nav-search-toggle"
              onClick={() => {
                if (searchOpen && !query.trim()) {
                  setSearchOpen(false);
                } else {
                  setSearchOpen(true);
                  setTimeout(() => searchInputRef.current?.focus(), 20);
                }
              }}
              aria-label="Tìm kiếm phim"
              title="Tìm kiếm phim"
            >
              ⌕
            </button>
            <input
              ref={searchInputRef}
              value={query}
              onChange={(e) => setQuery(e.target.value)}
              placeholder="Tìm tên phim hoặc thể loại..."
            />
            {query && (
              <button
                type="button"
                className="search-clear"
                onClick={() => {
                  setQuery('');
                  searchInputRef.current?.focus();
                }}
                title="Xóa tìm kiếm"
              >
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

          <div className="profile-menu" ref={profileMenuRef}>
            <button
              type="button"
              className="profile-trigger"
              onClick={() => setProfileMenuOpen((v) => !v)}
              aria-expanded={profileMenuOpen}
              aria-haspopup="menu"
              title="Tài khoản & đổi hồ sơ"
            >
              <span className="side-avatar" style={{ background: 'linear-gradient(135deg, #e50914, #831010)' }}>
                {user.display_name[0].toUpperCase()}
              </span>
              <span className="profile-trigger-name">{user.display_name}</span>
              <span className={`profile-caret ${profileMenuOpen ? 'open' : ''}`}>▾</span>
            </button>

            {profileMenuOpen && (
              <div className="profile-dropdown" role="menu">
                <div className="profile-dropdown-head">
                  <div className="side-avatar" style={{ background: 'linear-gradient(135deg, #e50914, #831010)' }}>
                    {user.display_name[0].toUpperCase()}
                  </div>
                  <div className="side-meta">
                    <b>{user.display_name}</b>
                    <small>ID #{user.user_id}</small>
                  </div>
                </div>
                <div className="profile-dropdown-meta">
                  <span className="pill pill-red">{engineBadge}</span>
                  {excludedGenres.length > 0 && (
                    <span className="pill">Ẩn {excludedGenres.length} thể loại</span>
                  )}
                </div>
                <div className="profile-dropdown-divider" />
                {user.is_new && (
                  <button type="button" className="profile-dropdown-item" onClick={() => goToPage('onboarding')}>
                    <span>✦</span> Khởi tạo gu phim
                  </button>
                )}
                <button type="button" className="profile-dropdown-item" onClick={() => goToPage('history')}>
                  <span>◷</span> Phim đã xem ({history.length})
                </button>
                <div className="profile-dropdown-divider" />
                <button type="button" className="profile-dropdown-item danger" onClick={signout}>
                  <span>⇄</span> Đổi hồ sơ / Đăng xuất
                </button>
              </div>
            )}
          </div>
        </div>
      </header>

      <nav className="mobile-bottom-nav" aria-label="Điều hướng di động">
        {navItems.map(([key, icon, label]) => (
          <button
            key={key}
            type="button"
            className={`mobile-nav-btn ${!query.trim() && page === key ? 'active' : ''}`}
            onClick={() => goToPage(key)}
          >
            <span className="nav-icon">{icon}</span>
            <span>{label}</span>
          </button>
        ))}
      </nav>

      <main className="main-area">
        {hasHeroBleed && (
          <section className="billboard-hero">
            {featured.poster_url && (
              <div
                className="billboard-bg"
                style={{ backgroundImage: `url(${featured.poster_url})` }}
              />
            )}
            <div className="billboard-vignette" />
            <div className="billboard-hero-container">
              <div className="billboard-inner">
                <div className="billboard-kicker">
                  <span className="pill pill-red">ĐỀ XUẤT #1 CHO BẠN</span>
                  <span className="pill">{engineBadge}</span>
                </div>
                <h1>{featured.title}</h1>
                <div className="billboard-meta">
                  {featured.score > 0 && (
                    <span className="match-badge">
                      {Math.min(99, Math.max(60, Math.round((featured.score / 5) * 100)))}% Phù hợp
                    </span>
                  )}
                  {featured.year && <span>{featured.year}</span>}
                  <span>{featured.genres || 'Chưa phân loại'}</span>
                  {featured.average_rating > 0 && (
                    <span className="hero-community-rating">
                      ★ {Number(featured.average_rating).toFixed(2)}
                    </span>
                  )}
                </div>
                <p className="billboard-desc">{buildHeroSummary(featured, source, meta)}</p>
                <div className="billboard-actions">
                  <button className="btn-red" onClick={() => setSelectedMovie(featured)}>
                    ★ Đánh giá &amp; Chi tiết
                  </button>
                  <button className="btn-glass" onClick={() => goToPage('streaming')}>
                    ⚡ Top Xu hướng
                  </button>
                </div>
              </div>
            </div>
          </section>
        )}

        <div className={`content ${hasHeroBleed ? 'has-hero' : ''}`}>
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
                      movie={withUserRating({ ...m, _sourceType: 'catalog' })}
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
                  <div className="row-header" style={hasHeroBleed ? { marginTop: 0 } : undefined}>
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
                              const prev = excludedGenres;
                              setExcludedGenres([]);
                              try {
                                await call(`/api/users/${user.user_id}/preferences`, {
                                  method: 'POST',
                                  body: JSON.stringify({ liked_genres: likedGenres, excluded_genres: [] }),
                                });
                                await refresh(user);
                              } catch (err) {
                                setExcludedGenres(prev);
                                setNotice(err?.message || 'Không thể đặt lại bộ lọc.');
                              }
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
                    <MovieRail depsKey={`recs-${items.length}-${items[0]?.movie_id || ''}`}>
                      {items.map((m) => (
                        <MovieCard
                          key={m.movie_id}
                          movie={{ ...m, _sourceType: 'als' }}
                          onSelect={setSelectedMovie}
                          onQuickRate={rate}
                        />
                      ))}
                    </MovieRail>
                  ) : (
                    <div className="empty-box">Chưa có phim phù hợp với bộ lọc hiện tại.</div>
                  )}

                  {trendingList.length > 0 && (
                    <>
                      <div className="row-header">
                        <div className="row-header-left">
                          <h2>Top 10 Xu hướng hôm nay</h2>
                          <span className={`pill ${streamIsLive ? 'pill-green' : ''}`}>
                            {streamIsLive ? '● LIVE' : 'Snapshot cuối'}
                          </span>
                        </div>
                        <button className="btn-link" onClick={() => setPage('streaming')}>
                          Giám sát luồng →
                        </button>
                      </div>
                      <MovieRail variant="top10-rail" depsKey={`top10-${trendingList.length}`}>
                        {trendingList.slice(0, 10).map((m) => {
                          const cardMovie = withUserRating({
                            ...m,
                            score: null,
                            average_rating: m.avg_rating,
                            rating_count: m.rating_count,
                            trendingRank: m.rank,
                            _sourceType: 'trending',
                          });
                          return (
                            <div
                              key={m.movie_id}
                              className="top10-item"
                              onClick={() => setSelectedMovie(cardMovie)}
                            >
                              <span className="top10-num">{m.rank}</span>
                              <MovieCard
                                movie={cardMovie}
                                onQuickRate={rate}
                                onSelect={setSelectedMovie}
                              />
                            </div>
                          );
                        })}
                      </MovieRail>
                    </>
                  )}

                  {homeRows.because_you_liked?.items?.length > 0 && (
                    <>
                      <div className="row-header">
                        <div className="row-header-left">
                          <h2>{homeRows.because_you_liked.title}</h2>
                        </div>
                      </div>
                      <MovieRail depsKey={`because-${homeRows.because_you_liked.id}-${homeRows.because_you_liked.items.length}`}>
                        {homeRows.because_you_liked.items.map((m) => (
                          <MovieCard
                            key={m.movie_id}
                            movie={withUserRating({ ...m, _sourceType: 'similar' })}
                            onSelect={setSelectedMovie}
                            onQuickRate={rate}
                          />
                        ))}
                      </MovieRail>
                    </>
                  )}

                  {homeRows.genre_rows?.map((row) => (
                    <div key={row.id}>
                      <div className="row-header">
                        <div className="row-header-left">
                          <h2>{row.title}</h2>
                          <span className="pill">{row.badge}</span>
                        </div>
                      </div>
                      <MovieRail depsKey={`${row.id}-${row.items.length}`}>
                        {row.items.map((m) => (
                          <MovieCard
                            key={m.movie_id}
                            movie={withUserRating({ ...m, _sourceType: 'genre' })}
                            onSelect={setSelectedMovie}
                            onQuickRate={rate}
                          />
                        ))}
                      </MovieRail>
                    </div>
                  ))}

                  <div className="row-header">
                    <h2>Đã xem &amp; Đánh giá gần đây</h2>
                    <button className="btn-link" onClick={() => setPage('history')}>
                      Xem tất cả ({history.length}) →
                    </button>
                  </div>
                  {history.length ? (
                    <MovieRail depsKey={`hist-${history.length}-${history[0]?.movie_id || ''}`}>
                      {history.slice(0, 10).map((m) => (
                        <MovieCard
                          key={m.movie_id}
                          movie={{ ...m, _sourceType: 'history' }}
                          onSelect={setSelectedMovie}
                          onQuickRate={rate}
                        />
                      ))}
                    </MovieRail>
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
                        Chọn thể loại yêu thích rồi tự chấm 1–5 sao cho vài bộ phim bạn đã xem để kích hoạt gợi ý ALS Folding-in.
                      </p>
                    </div>
                    <button
                      className="btn-red"
                      onClick={async () => {
                        try {
                          await refresh(user);
                          setPage('home');
                        } catch (err) {
                          setNotice(err?.message || 'Không tải được danh sách gợi ý.');
                        }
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
                        {genres.map((g) => {
                          const isLiked = likedGenres.includes(g.genre);
                          return (
                            <button
                              key={`excl-${g.genre}`}
                              disabled={isLiked}
                              title={isLiked ? 'Đã chọn ở mục Yêu thích' : undefined}
                              className={`chip ${excludedGenres.includes(g.genre) ? 'excl' : ''}`}
                              onClick={() => toggleExcluded(g.genre)}
                            >
                              {excludedGenres.includes(g.genre) ? '× ' : ''}
                              {g.genre}
                            </button>
                          );
                        })}
                      </div>
                    </div>

                    <div style={{ display: 'flex', alignItems: 'center', gap: 10, flexWrap: 'wrap' }}>
                      <button
                        className="btn-glass"
                        onClick={async () => {
                          try {
                            await loadOnboarding(user.user_id, likedGenres, excludedGenres, skippedIds);
                            await refresh(user);
                            setNotice('Đã cập nhật danh sách phim mẫu theo sở thích mới.');
                          } catch (err) {
                            setNotice(err?.message || 'Không cập nhật được phim mẫu.');
                          }
                        }}
                      >
                        Cập nhật
                      </button>
                      {(likedGenres.length > 0 || excludedGenres.length > 0 || skippedIds.length > 0) && (
                        <button
                          type="button"
                          className="btn-link"
                          style={{ padding: '8px 10px' }}
                          onClick={async () => {
                            const prevLiked = likedGenres;
                            const prevExcl = excludedGenres;
                            const prevSkipped = skippedIds;
                            setLikedGenres([]);
                            setExcludedGenres([]);
                            setSkippedIds([]);
                            try {
                              await loadOnboarding(user.user_id, [], [], []);
                              await refresh(user);
                              setNotice('Đã đặt lại toàn bộ bộ lọc thể loại.');
                            } catch (err) {
                              setLikedGenres(prevLiked);
                              setExcludedGenres(prevExcl);
                              setSkippedIds(prevSkipped);
                              setNotice(err?.message || 'Không đặt lại được bộ lọc.');
                            }
                          }}
                        >
                          Xóa bộ lọc
                        </button>
                      )}
                    </div>
                  </div>

                  <div className="grid-cards">
                    {onboardingMovies.map((m) => (
                      <MovieCard
                        key={m.movie_id}
                        movie={withUserRating({ ...m, _sourceType: 'onboarding' })}
                        quickOnboarding
                        onSelect={setSelectedMovie}
                        onQuickRate={rate}
                        onSkip={(movieId) => {
                          const nextSkipped = [...skippedIds, movieId];
                          setSkippedIds(nextSkipped);
                          setOnboardingMovies((prev) => {
                            const remaining = prev.filter((item) => item.movie_id !== movieId);
                            if (remaining.length === 0) {
                              loadOnboarding(user.user_id, likedGenres, excludedGenres, nextSkipped).catch((err) =>
                                setNotice(err?.message || 'Không tải thêm được phim mẫu.')
                              );
                            }
                            return remaining;
                          });
                        }}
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
                        <i className={`live-dot ${streamIsLive ? '' : 'idle'}`} />
                        <b>Spark Structured Streaming</b>
                      </span>
                      <span className={`pill ${streamIsLive ? 'pill-green' : ''}`}>
                        {streamIsLive ? '● LIVE' : 'Snapshot cuối'}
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
                      <span style={{ fontSize: 12, color: '#b3b3b3', fontWeight: 600 }}>Tự động:</span>
                      {[
                        [3, '3s'],
                        [60, '1p'],
                        [0, 'Tắt'],
                      ].map(([sec, label]) => (
                        <button
                          key={sec}
                          className={`chip ${refreshSec === sec ? 'like' : ''}`}
                          onClick={() => setRefreshSec(sec)}
                        >
                          {label}
                        </button>
                      ))}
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
                          <span style={{ fontSize: 12, color: '#888' }}>
                            Cập nhật: {formatVietnamTime(streamData.updated_at)}
                          </span>
                        )}
                      </div>

                      <MovieRail variant="top10-rail" depsKey={`stream-top10-${trendingList.length}`}>
                        {trendingList.slice(0, 10).map((m) => {
                          const cardMovie = withUserRating({
                            ...m,
                            score: null,
                            average_rating: m.avg_rating,
                            rating_count: m.rating_count,
                            trendingRank: m.rank,
                            _sourceType: 'trending',
                          });
                          return (
                            <div
                              key={m.movie_id}
                              className="top10-item"
                              onClick={() => setSelectedMovie(cardMovie)}
                            >
                              <span className="top10-num">{m.rank}</span>
                              <MovieCard
                                movie={cardMovie}
                                onQuickRate={rate}
                                onSelect={setSelectedMovie}
                              />
                            </div>
                          );
                        })}
                      </MovieRail>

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
                                  {b.events_in_window} lượt • {b.processing_ms} ms • {formatVietnamTime(b.processed_at)}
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
                          movie={{ ...m, _sourceType: 'history' }}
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
          onClick={() => smoothScrollToTop(420)}
          title="Cuộn lên đầu trang"
        >
          ↑ Lên đầu
        </button>
      )}

      {selectedMovie && (
        <MovieDetailModal
          key={`${selectedMovie.movie_id}-${selectedMovie._startEdit ? 'edit' : 'view'}`}
          movie={selectedMovie}
          userId={user.user_id}
          engineSource={source}
          withUserRating={withUserRating}
          onClose={() => setSelectedMovie(null)}
          onRate={rate}
          onSelectMovie={setSelectedMovie}
        />
      )}
    </div>
  );
}
