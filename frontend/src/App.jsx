import { useCallback, useEffect, useState } from 'react';

const API = import.meta.env.VITE_API_URL || 'http://localhost:8000';

async function call(path, options = {}) {
  const response = await fetch(API + path, {
    headers: { 'Content-Type': 'application/json' },
    ...options,
  });
  const body = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(body.detail || 'Đã xảy ra lỗi khi kết nối máy chủ API.');
  return body;
}

const readSession = () => {
  try {
    return JSON.parse(localStorage.getItem('reelmate-user') || 'null');
  } catch {
    return null;
  }
};

const SOURCE_LABELS = {
  spark_als: {
    eyebrow: 'APACHE SPARK MLLIB ALS • TẦNG GOLD (BATCH)',
    title: 'Danh sách phim gợi ý cá nhân hóa',
    desc: 'Truy xuất từ kết quả huấn luyện phân tán Apache Spark MLlib ALS lưu tại tầng Gold (Parquet).',
    badge: 'Spark MLlib ALS (Batch Gold)',
    scoreLabel: 'điểm dự đoán',
  },
  als_folding_in: {
    eyebrow: 'ALS FOLDING-IN • SUY LUẬN TRỰC TUYẾN (ONLINE COLD-START)',
    title: 'Gợi ý cá nhân hóa trực tuyến (ALS Folding-in)',
    desc: 'Vector đặc trưng người dùng được giải trực tiếp bằng hồi quy Ridge có trọng số từ ma trận itemFactors mà không cần huấn luyện lại mô hình.',
    badge: 'ALS Folding-in (Online Ridge)',
    scoreLabel: 'điểm dự đoán',
  },
  popular: {
    eyebrow: 'BAYESIAN AVERAGE • KHỞI TẠO COLD-START (0 ĐÁNH GIÁ)',
    title: 'Danh mục phim uy tín khởi tạo',
    desc: 'Hồ sơ chưa có dữ liệu đánh giá. Hãy mở mục Khởi tạo Cold-Start hoặc đánh giá tối thiểu 1 phim để kích hoạt cơ chế ALS Folding-in.',
    badge: 'Bayesian Average (Cold-Start)',
    scoreLabel: 'điểm Bayesian',
  },
};

function Auth({ onAuth }) {
  const [mode, setMode] = useState('login');
  const [userId, setId] = useState('');
  const [name, setName] = useState('');
  const [error, setError] = useState('');

  async function submit(e) {
    e.preventDefault();
    setError('');
    try {
      const user =
        mode === 'login'
          ? await call('/api/auth/login', {
              method: 'POST',
              body: JSON.stringify({ user_id: Number(userId) }),
            })
          : await call('/api/auth/register', {
              method: 'POST',
              body: JSON.stringify({ display_name: name }),
            });
      onAuth(user);
    } catch (err) {
      setError(err.message);
    }
  }

  return (
    <main className="auth">
      <section className="auth-art">
        <div className="logo">
          <i>M</i> MovieRecs
        </div>
        <div className="art-copy">
          <small>ĐỒ ÁN IT4931 • LƯU TRỮ &amp; XỬ LÝ DỮ LIỆU LỚN</small>
          <h1>
            Hệ thống Gợi ý Phim
            <br />
            Cá nhân hóa.
          </h1>
          <p>
            Kiến trúc Medallion Lakehouse (Bronze – Silver – Gold) kết hợp Apache Spark MLlib ALS,
            suy luận trực tuyến ALS Folding-in và Speed Layer Spark Structured Streaming trên tập
            dữ liệu MovieLens 25M.
          </p>
        </div>
        <div className="art-orb orb1" />
        <div className="art-orb orb2" />
        <span className="art-ticket">
          IT4931
          <br />
          <b>NHÓM 7</b>
        </span>
      </section>

      <section className="auth-form">
        <div className="form-inner">
          <div className="logo mobile-logo">
            <i>M</i> MovieRecs
          </div>
          <small>GIAO DIỆN TRÌNH DIỄN HỆ THỐNG</small>
          <h2>{mode === 'login' ? 'Đăng nhập thực nghiệm' : 'Khởi tạo hồ sơ Cold-Start'}</h2>
          <p>
            {mode === 'login'
              ? 'Nhập User ID đã tồn tại trong tầng Gold để kiểm thử gợi ý Spark ALS (Batch).'
              : 'Tạo tài khoản người dùng mới để trình diễn quy trình Onboarding chọn thể loại và suy luận ALS Folding-in theo thời gian thực.'}
          </p>

          <form onSubmit={submit}>
            {mode === 'login' ? (
              <label>
                Mã người dùng (User ID)
                <input
                  required
                  type="number"
                  min="1"
                  value={userId}
                  onChange={(e) => setId(e.target.value)}
                  placeholder="Ví dụ: 1, 2, 42"
                />
              </label>
            ) : (
              <label>
                Tên hiển thị hồ sơ
                <input
                  required
                  maxLength="60"
                  value={name}
                  onChange={(e) => setName(e.target.value)}
                  placeholder="Ví dụ: Hội đồng Đánh giá / Sinh viên thử nghiệm"
                />
              </label>
            )}
            {error && <div className="error">{error}</div>}
            <button className="primary">
              {mode === 'login' ? 'Đăng nhập hệ thống' : 'Khởi tạo hồ sơ mới'}
            </button>
          </form>

          <div className="switch">
            {mode === 'login' ? 'Cần kiểm thử người dùng mới (Cold-Start)?' : 'Đã có mã User ID?'}{' '}
            <button
              onClick={() => {
                setMode(mode === 'login' ? 'register' : 'login');
                setError('');
              }}
            >
              {mode === 'login' ? 'Khởi tạo hồ sơ' : 'Đăng nhập'}
            </button>
          </div>
          <div className="hint">
            Tài khoản hiện hữu sử dụng User ID có trong tầng Gold (Spark ALS). Hồ sơ tạo mới được
            cấp ID riêng trên SQLite cục bộ, hỗ trợ Onboarding chọn thể loại và tự động kích hoạt
            ALS Folding-in ngay sau lượt đánh giá đầu tiên.
          </div>
        </div>
      </section>
    </main>
  );
}

function Card({ movie, onRate, currentRating, scoreLabel, quickMode = false }) {
  const [rating, setRating] = useState(currentRating ? String(currentRating) : '');
  const [message, setMessage] = useState('');

  const displayScore = currentRating
    ? movie.user_rating
    : movie.score || movie.average_rating || movie.user_rating;
  const displayLabel = currentRating
    ? 'điểm đã đánh giá'
    : scoreLabel || (movie.score ? 'điểm gợi ý' : 'trung bình');

  const submitQuick = async (val) => {
    try {
      setRating(String(val));
      await onRate(movie.movie_id, val);
      setMessage(`Đã chấm ${val.toFixed(1)}★ ✓`);
    } catch (err) {
      setMessage(err.message);
    }
  };

  return (
    <article className="card">
      <div className="poster">
        <span>{movie.year || 'MOVIELENS'}</span>
      </div>
      <div className="card-body">
        <div className="genre">{movie.genres || 'Chưa phân loại'}</div>
        <h3>{movie.title}</h3>
        <div className="score">
          <b>★</b> {displayScore}
          <span>{displayLabel}</span>
          <em>{Number(movie.rating_count || 0).toLocaleString('vi-VN')} lượt đánh giá</em>
        </div>
        {onRate && !quickMode && (
          <div className="rate">
            <select value={rating} onChange={(e) => setRating(e.target.value)}>
              <option value="">Chọn mức đánh giá…</option>
              {[0.5, 1, 1.5, 2, 2.5, 3, 3.5, 4, 4.5, 5].map((n) => (
                <option key={n} value={n}>
                  {n.toFixed(1)} sao
                </option>
              ))}
            </select>
            <button
              disabled={!rating}
              onClick={async () => {
                try {
                  await onRate(movie.movie_id, Number(rating));
                  setMessage('Đã lưu ✓');
                } catch (err) {
                  setMessage(err.message);
                }
              }}
            >
              Lưu điểm
            </button>
            <small>{message}</small>
          </div>
        )}
        {onRate && quickMode && (
          <div className="quick-rate">
            <button className="q-high" onClick={() => submitQuick(5.0)}>
              Rất thích (5★)
            </button>
            <button className="q-mid" onClick={() => submitQuick(4.0)}>
              Khá hay (4★)
            </button>
            <button className="q-low" onClick={() => submitQuick(1.5)}>
              Không hợp (1.5★)
            </button>
            {message && <small>{message}</small>}
          </div>
        )}
      </div>
    </article>
  );
}

export default function App() {
  const [user, setUser] = useState(readSession);
  const [page, setPage] = useState('home');
  const [items, setItems] = useState([]);
  const [history, setHistory] = useState([]);
  const [query, setQuery] = useState('');
  const [source, setSource] = useState('');
  const [meta, setMeta] = useState(null);
  const [notice, setNotice] = useState('');
  const [busy, setBusy] = useState(false);

  // State cho Onboarding Cold-Start (Chọn thể loại yêu thích / loại trừ)
  const [genres, setGenres] = useState([]);
  const [likedGenres, setLikedGenres] = useState([]);
  const [excludedGenres, setExcludedGenres] = useState([]);
  const [onboardingMovies, setOnboardingMovies] = useState([]);

  // State cho Speed Layer (Spark Structured Streaming)
  const [streamData, setStreamData] = useState(null);
  const [autoRefresh, setAutoRefresh] = useState(true);

  const authenticate = useCallback((profile, targetPage = 'home') => {
    setUser(profile);
    localStorage.setItem('reelmate-user', JSON.stringify(profile));
    setPage(targetPage);
  }, []);

  const refresh = useCallback(async (profile) => {
    const [recs, hist, prefs] = await Promise.all([
      call(`/api/users/${profile.user_id}/recommendations`),
      call(`/api/users/${profile.user_id}/history`),
      call(`/api/users/${profile.user_id}/preferences`),
    ]);
    setItems(recs.items);
    setSource(recs.source);
    setMeta(recs.meta || null);
    setHistory(hist.items);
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
    } catch (err) {
      setNotice(err.message);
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
        authenticate(profile);
        await refresh(profile);
      })
      .catch(() => {
        localStorage.removeItem('reelmate-user');
        setUser(null);
      })
      .finally(() => setBusy(false));
  }, []);

  useEffect(() => {
    if (page !== 'discover' || !user) return;
    const timer = setTimeout(
      () =>
        call(`/api/movies?q=${encodeURIComponent(query)}&limit=48`)
          .then((result) => setItems(result.items))
          .catch((err) => setNotice(err.message)),
      180
    );
    return () => clearTimeout(timer);
  }, [page, query, user]);

  useEffect(() => {
    if (page !== 'onboarding' || !user) return;
    if (!genres.length) {
      call('/api/genres')
        .then((res) => setGenres(res.items || []))
        .catch(() => {});
    }
    loadOnboarding(user.user_id, likedGenres, excludedGenres).catch((err) =>
      setNotice(err.message)
    );
  }, [page, user]);

  useEffect(() => {
    if (page !== 'streaming' || !user) return;
    loadStreaming();
    if (!autoRefresh) return;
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
        `Đã ghi nhận đánh giá (${rating.toFixed(1)}★) và cập nhật gợi ý bằng ALS Folding-in trong ${recs.meta.total_ms.toFixed(2)} ms (giải nghiệm Ridge: ${recs.meta.solve_ms.toFixed(3)} ms, đầu vào: ${recs.meta.matched_ratings} phim).`
      );
    }
    if (page === 'discover') {
      setItems((await call(`/api/movies?q=${encodeURIComponent(query)}&limit=48`)).items);
    }
    if (page === 'onboarding') {
      await loadOnboarding(user.user_id, likedGenres, excludedGenres);
    }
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
      <Auth
        onAuth={async (profile) => {
          const gRes = await call('/api/genres').catch(() => ({ items: [] }));
          setGenres(gRes.items || []);
          authenticate(profile, profile.is_new ? 'onboarding' : 'home');
          await refresh(profile);
          if (profile.is_new) {
            setNotice(
              `Đã khởi tạo hồ sơ thực nghiệm "${profile.display_name}" (User ID: ${profile.user_id}). Hãy chọn thể loại yêu thích và đánh giá nhanh 1–3 bộ phim bên dưới để kích hoạt suy luận trực tuyến ALS Folding-in.`
            );
          }
        }}
      />
    );
  }

  const signout = () => {
    localStorage.removeItem('reelmate-user');
    setUser(null);
    setPage('home');
  };

  const sourceInfo = SOURCE_LABELS[source] || SOURCE_LABELS.popular;

  const cards = (list, allowRating = true, scoreLabel = null, quickMode = false) =>
    list.length ? (
      <div className="grid">
        {list.map((m) => (
          <Card
            key={m.movie_id}
            movie={m}
            onRate={allowRating ? rate : null}
            currentRating={m.user_rating}
            scoreLabel={scoreLabel}
            quickMode={quickMode}
          />
        ))}
      </div>
    ) : (
      <div className="empty">
        <b>✦</b>
        <h3>Chưa có dữ liệu hiển thị</h3>
        <p>Chuyển sang mục Khởi tạo Cold-Start hoặc Danh mục &amp; Đánh giá để chọn và chấm điểm phim.</p>
        <button className="outline" onClick={() => setPage('discover')}>
          Mở danh mục phim
        </button>
      </div>
    );

  const pageName = {
    home: 'Tổng quan & Gợi ý',
    onboarding: 'Khởi tạo Cold-Start',
    streaming: 'Xu hướng Luồng (Streaming)',
    discover: 'Danh mục & Đánh giá',
    history: 'Lịch sử đánh giá',
  }[page];

  const maxTrendCount =
    streamData && streamData.top_movies && streamData.top_movies.length
      ? Math.max(...streamData.top_movies.map((m) => m.rating_count), 1)
      : 1;

  return (
    <div className="layout">
      <aside className="sidebar">
        <div className="logo">
          <i>M</i> MovieRecs
        </div>
        <small className="nav-label">ĐIỀU HƯỚNG</small>
        <nav>
          {[
            ['home', '⌂', 'Tổng quan & Gợi ý'],
            ['onboarding', '✦', 'Khởi tạo Cold-Start'],
            ['streaming', '⚡', 'Xu hướng Luồng'],
            ['discover', '⌕', 'Danh mục & Đánh giá'],
            ['history', '◷', 'Lịch sử đánh giá'],
          ].map(([key, icon, label]) => (
            <button
              key={key}
              className={page === key ? 'selected' : ''}
              onClick={() => {
                setPage(key);
                setNotice('');
                if (key === 'home' && user) refresh(user);
              }}
            >
              <span>{icon}</span>
              {label}
            </button>
          ))}
        </nav>
        <div className="side-user">
          <div className="avatar">{user.display_name[0].toUpperCase()}</div>
          <div>
            <b>{user.display_name}</b>
            <small>
              ID {user.user_id} • {user.is_new ? 'Hồ sơ mới' : 'Tầng Gold'}
            </small>
          </div>
          <button className="logout" onClick={signout} title="Đăng xuất">
            ↗
          </button>
        </div>
      </aside>

      <main className="main">
        <header className="top">
          <small>HỆ THỐNG GỢI Ý PHIM • IT4931 / {pageName.toUpperCase()}</small>
          <span>
            ● MOVIELENS 25M • APACHE SPARK <i>{user.display_name[0].toUpperCase()}</i>
          </span>
        </header>

        <div className="content">
          {notice && (
            <div className="notice">
              {notice}
              <button onClick={() => setNotice('')}>×</button>
            </div>
          )}

          {busy ? (
            <p className="loading">Đang nạp dữ liệu từ máy chủ API…</p>
          ) : (
            <>
              {page === 'home' && (
                <>
                  <section className="hero">
                    <div>
                      <small>HỆ THỐNG GỢI Ý CÁ NHÂN HÓA • APACHE SPARK</small>
                      <h1>
                        Hồ sơ: {user.display_name} <b>✦</b>
                      </h1>
                      <p>{sourceInfo.desc}</p>
                      <div className="hero-actions">
                        <button className="primary" onClick={() => setPage('onboarding')}>
                          Khởi tạo Cold-Start (Chọn thể loại) →
                        </button>
                        <button className="outline" onClick={() => setPage('streaming')}>
                          Xem Xu hướng Streaming ⚡
                        </button>
                      </div>
                    </div>
                    <div className="hero-art">
                      <i />
                      <i />
                      <span>
                        IT4931
                        <br />
                        <b>NHÓM 7</b>
                      </span>
                    </div>
                  </section>

                  <div className="engine-bar">
                    <div>
                      <small>PHƯƠNG PHÁP SUY LUẬN ĐANG HOẠT ĐỘNG</small>
                      <strong>{sourceInfo.badge}</strong>
                    </div>
                    {source === 'als_folding_in' && meta && (
                      <>
                        <div>
                          <small>ĐỘ TRỄ GIẢI NGHIỆM RIDGE</small>
                          <strong>
                            {meta.solve_ms.toFixed(3)} ms (Tổng: {meta.total_ms.toFixed(2)} ms)
                          </strong>
                        </div>
                        <div>
                          <small>THAM SỐ MÔ HÌNH</small>
                          <strong>
                            rank = {meta.rank} • λ = {meta.reg_param} • n = {meta.matched_ratings} phim
                          </strong>
                        </div>
                      </>
                    )}
                    {source === 'spark_als' && meta && (
                      <>
                        <div>
                          <small>NGUỒN PHỤC VỤ</small>
                          <strong>Tầng Gold (Parquet Snappy)</strong>
                        </div>
                        <div>
                          <small>THAM SỐ MÔ HÌNH</small>
                          <strong>
                            rank = {meta.rank} • λ = {meta.reg_param}
                          </strong>
                        </div>
                      </>
                    )}
                    {source === 'popular' && (
                      <div>
                        <small>TRẠNG THÁI COLD-START</small>
                        <strong>0 đánh giá — Chấm tối thiểu 1 phim để kích hoạt ALS Folding-in</strong>
                      </div>
                    )}
                    {meta && meta.excluded_genres && meta.excluded_genres.length > 0 && (
                      <div>
                        <small>BỘ LỌC LOẠI TRỪ THỂ LOẠI</small>
                        <strong>Đã loại: {meta.excluded_genres.join(', ')}</strong>
                      </div>
                    )}
                  </div>

                  <div className="section-title">
                    <div>
                      <small>{sourceInfo.eyebrow}</small>
                      <h2>{sourceInfo.title}</h2>
                      <p>{sourceInfo.desc}</p>
                    </div>
                    <button className="link" onClick={() => setPage('discover')}>
                      Xem toàn bộ danh mục →
                    </button>
                  </div>
                  {cards(items, true, sourceInfo.scoreLabel)}

                  <div className="section-title">
                    <div>
                      <small>LỊCH SỬ TƯƠNG TÁC NGƯỜI DÙNG</small>
                      <h2>Các phim đã đánh giá gần đây</h2>
                    </div>
                    <button className="link" onClick={() => setPage('history')}>
                      Xem đầy đủ ({history.length}) →
                    </button>
                  </div>
                  {history.length ? (
                    <div className="history-strip">
                      {history.slice(0, 4).map((m) => (
                        <div key={m.movie_id}>
                          <b>{m.title}</b>
                          <span>{m.genres}</span>
                          <strong>★ {m.user_rating}</strong>
                        </div>
                      ))}
                    </div>
                  ) : (
                    <div className="empty-inline">
                      Hồ sơ hiện chưa có bản ghi đánh giá nào.{' '}
                      <button onClick={() => setPage('onboarding')}>
                        Mở quy trình Khởi tạo Cold-Start →
                      </button>
                    </div>
                  )}
                </>
              )}

              {page === 'onboarding' && (
                <>
                  <div className="page-heading">
                    <small>INTERACTIVE COLD-START ONBOARDING • ALS FOLDING-IN</small>
                    <h1>Khởi tạo Hồ sơ &amp; Chọn Thể loại</h1>
                    <p>
                      Chọn các thể loại yêu thích và thể loại muốn loại trừ, sau đó đánh giá nhanh
                      1–3 bộ phim tiêu biểu để kích hoạt suy luận trực tuyến ALS Folding-in (&lt; 1 ms).
                    </p>
                  </div>

                  <div className="panel-box">
                    <div className="panel-row">
                      <small>BƯỚC 1A — CHỌN THỂ LOẠI YÊU THÍCH ({likedGenres.length} đã chọn)</small>
                      <div className="chip-list">
                        {genres.map((g) => (
                          <button
                            key={`like-${g.genre}`}
                            className={`chip ${likedGenres.includes(g.genre) ? 'chip-like' : ''}`}
                            onClick={() => toggleLiked(g.genre)}
                          >
                            {likedGenres.includes(g.genre) ? '✓ ' : '+ '}
                            {g.genre}
                          </button>
                        ))}
                      </div>
                    </div>

                    <div className="panel-row">
                      <small>BƯỚC 1B — CHỌN THỂ LOẠI MUỐN LOẠI TRỪ ({excludedGenres.length} đã chọn)</small>
                      <div className="chip-list">
                        {genres.map((g) => (
                          <button
                            key={`excl-${g.genre}`}
                            className={`chip ${excludedGenres.includes(g.genre) ? 'chip-excl' : ''}`}
                            onClick={() => toggleExcluded(g.genre)}
                          >
                            {excludedGenres.includes(g.genre) ? '× ' : ''}
                            {g.genre}
                          </button>
                        ))}
                      </div>
                    </div>

                    <div className="panel-actions">
                      <button
                        className="primary"
                        onClick={async () => {
                          await loadOnboarding(user.user_id, likedGenres, excludedGenres);
                          await refresh(user);
                          setNotice(
                            `Đã lưu cấu hình thể loại (Yêu thích: ${likedGenres.join(', ') || 'Tất cả'} | Loại trừ: ${excludedGenres.join(', ') || 'Không'}).`
                          );
                        }}
                      >
                        Cập nhật danh sách 8 phim mẫu
                      </button>
                      <button
                        className="outline"
                        onClick={async () => {
                          await refresh(user);
                          setPage('home');
                        }}
                      >
                        Xem kết quả gợi ý ALS Folding-in ({history.length} phim đã chấm) →
                      </button>
                    </div>
                  </div>

                  <div className="section-title">
                    <div>
                      <small>BƯỚC 2 — ĐÁNH GIÁ NHANH PHIM TIÊU BIỂU (THUỘC MA TRẬN ITEMFACTORS)</small>
                      <h2>Chọn nhanh mức độ phù hợp</h2>
                      <p>
                        Mỗi lượt bấm sẽ lập tức cập nhật hồ sơ SQLite và giải nghiệm vector sở thích
                        bằng ALS Folding-in.
                      </p>
                    </div>
                  </div>
                  {cards(onboardingMovies, true, 'trung bình', true)}
                </>
              )}

              {page === 'streaming' && (
                <>
                  <div className="page-heading">
                    <small>SPEED LAYER • APACHE SPARK STRUCTURED STREAMING</small>
                    <h1>Giám sát Xu hướng Phim Thịnh hành Thời gian thực</h1>
                    <p>
                      Tổng hợp các lượt đánh giá từ luồng micro-batch (Watermarking 10 phút, Sliding
                      Window 10 phút trượt mỗi 2 phút, kiểm tra tính hợp lệ đầu vào).
                    </p>
                  </div>

                  <div className="stream-controls">
                    <button className="primary" onClick={loadStreaming}>
                      Làm mới dữ liệu luồng
                    </button>
                    <button
                      className="outline"
                      onClick={() => setAutoRefresh((v) => !v)}
                    >
                      Tự động làm mới 3s: {autoRefresh ? 'ĐANG BẬT ●' : 'ĐÃ TẮT ○'}
                    </button>
                    {streamData && streamData.updated_at && (
                      <span className="stream-time">Cập nhật lúc: {streamData.updated_at}</span>
                    )}
                  </div>

                  {streamData && streamData.status === 'active' && streamData.current_window ? (
                    <>
                      <div className="summary summary-4">
                        <b>
                          #{streamData.batch_id}
                          <small>
                            Micro-batch mới nhất ({streamData.processing_ms} ms)
                          </small>
                        </b>
                        <b>
                          {Number(streamData.current_window.total_events || 0).toLocaleString('vi-VN')}
                          <small>
                            Sự kiện hợp lệ ({streamData.current_window.active_movies} phim)
                          </small>
                        </b>
                        <b>
                          10p / 2p
                          <small>Cửa sổ trượt (Sliding Window)</small>
                        </b>
                        <b>
                          10 phút
                          <small>Ngưỡng Watermark xử lý trễ</small>
                        </b>
                      </div>

                      <div className="panel-box">
                        <div className="section-title" style={{ marginTop: 0 }}>
                          <div>
                            <small>
                              CỬA SỔ HOẠT ĐỘNG: {streamData.current_window.window_start} →{' '}
                              {streamData.current_window.window_end} UTC
                            </small>
                            <h2>Top phim thịnh hành (Real-time Trending Movies)</h2>
                          </div>
                        </div>

                        <div className="trend-list">
                          {(streamData.top_movies || []).map((m) => (
                            <div key={m.movie_id} className="trend-row">
                              <span className="trend-rank">#{m.rank}</span>
                              <div className="trend-meta">
                                <b>
                                  {m.title} {m.year ? `(${m.year})` : ''}
                                </b>
                                <small>{m.genres || 'Chưa phân loại'}</small>
                              </div>
                              <div className="trend-bar-wrap">
                                <div
                                  className="trend-bar"
                                  style={{
                                    width: `${Math.max(8, Math.round((m.rating_count / maxTrendCount) * 100))}%`,
                                  }}
                                />
                              </div>
                              <div className="trend-stats">
                                <strong>{m.rating_count} lượt</strong>
                                <small>★ {Number(m.avg_rating).toFixed(2)}</small>
                              </div>
                            </div>
                          ))}
                        </div>
                      </div>

                      <div className="section-title">
                        <div>
                          <small>NHẬT KÝ THỰC THI MICRO-BATCH</small>
                          <h2>Lịch sử các lô xử lý gần nhất</h2>
                        </div>
                      </div>
                      <div className="history-strip">
                        {[...(streamData.batch_history || [])].reverse().map((b) => (
                          <div key={`${b.batch_id}-${b.processed_at}`}>
                            <b>Batch #{b.batch_id} — Dẫn đầu: {b.top_movie}</b>
                            <span>
                              {b.events_in_window} lượt / {b.active_movies} phim • {b.processing_ms} ms
                            </span>
                            <strong>{b.processed_at}</strong>
                          </div>
                        ))}
                      </div>
                    </>
                  ) : (
                    <div className="empty">
                      <b>⚡</b>
                      <h3>Speed Layer đang chờ dữ liệu luồng</h3>
                      <p>
                        {streamData?.hint ||
                          'Khởi chạy producer và Spark Structured Streaming để xem bảng xếp hạng phim thịnh hành thời gian thực.'}
                      </p>
                    </div>
                  )}
                </>
              )}

              {page === 'discover' && (
                <>
                  <div className="page-heading">
                    <small>DANH MỤC TẦNG SILVER (MOVIELENS 25M)</small>
                    <h1>Danh mục &amp; Đánh giá phim</h1>
                    <p>
                      Tìm kiếm phim theo tên hoặc thể loại và ghi nhận đánh giá (thang 0.5 – 5.0
                      sao) để hệ thống tự động cập nhật gợi ý trực tuyến.
                    </p>
                  </div>
                  <div className="search">
                    <span>⌕</span>
                    <input
                      value={query}
                      onChange={(e) => setQuery(e.target.value)}
                      placeholder="Nhập tên phim hoặc thể loại (ví dụ: Toy Story, Sci-Fi, Drama)…"
                    />
                  </div>
                  {cards(items, true, 'trung bình')}
                </>
              )}

              {page === 'history' && (
                <>
                  <div className="page-heading">
                    <small>DỮ LIỆU ĐÁNH GIÁ ĐÃ GHI NHẬN</small>
                    <h1>Lịch sử đánh giá</h1>
                    <p>
                      Tổng hợp lịch sử đánh giá từ tầng Silver và các đánh giá bổ sung trong phiên
                      thực nghiệm (SQLite).
                    </p>
                  </div>
                  <div className="summary">
                    <b>
                      {history.length}
                      <small>Tổng số phim đã đánh giá</small>
                    </b>
                    <b>
                      {history.length
                        ? (
                            history.reduce((s, m) => s + m.user_rating, 0) / history.length
                          ).toFixed(2)
                        : '—'}
                      <small>Điểm đánh giá trung bình</small>
                    </b>
                  </div>
                  {cards(history, false, 'điểm đã đánh giá')}
                </>
              )}
            </>
          )}
        </div>

        <footer>
          Đồ án IT4931 – Lưu trữ và Xử lý Dữ liệu lớn (Nhóm 7 – Đại học Bách Khoa Hà Nội)
          <span>Apache Spark MLlib ALS • Online ALS Folding-in • Structured Streaming</span>
        </footer>
      </main>
    </div>
  );
}
