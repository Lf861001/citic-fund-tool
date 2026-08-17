import { useEffect, useState } from 'react'
import './App.css'

const RISK_OPTIONS = ['低风险', '较低风险', '中等风险', '较高风险', '高风险']
const STATUS_OPTIONS = ['开放期', '募集期', '停止申购', '停止赎回', '停止交易', '产品封闭', '发行成功']
const CURRENCY_OPTIONS = ['人民币', '非人民币']

function formatNumber(value) {
  return value == null ? '--' : Number(value).toLocaleString('zh-CN')
}

function formatRate(value, text) {
  if (text) return text
  return value == null ? '--' : `${(Number(value) * 100).toFixed(4)}%`
}

function toggleValue(values, value) {
  return values.includes(value) ? values.filter((item) => item !== value) : [...values, value]
}

function MultiSelect({ label, options, values, onChange }) {
  return (
    <fieldset className="multi-select">
      <legend>{label}</legend>
      <div className="chip-grid">
        {options.map((option) => (
          <label className={values.includes(option) ? 'filter-chip selected' : 'filter-chip'} key={option}>
            <input type="checkbox" checked={values.includes(option)} onChange={() => onChange(toggleValue(values, option))} />
            <span>{option}</span>
          </label>
        ))}
      </div>
    </fieldset>
  )
}

function RateComparison({ product }) {
  if (product.income_rate_gap_pp == null) return <span className="comparison-note">数据不足</span>
  const gap = Number(product.income_rate_gap_pp)
  const tone = Math.abs(gap) <= 0.1 ? 'close' : gap > 0 ? 'theoretical-high' : 'actual-high'
  return (
    <div className={`rate-comparison ${tone}`} title={product.income_rate_gap_reason}>
      <strong>{gap > 0 ? '+' : ''}{gap.toFixed(4)} 个百分点</strong>
      <span>{product.income_rate_comparison}</span>
      <small>{product.income_rate_gap_reason}</small>
    </div>
  )
}

function ProductDate({ product }) {
  if (product.ipo_start_date) return <><strong>{product.ipo_start_date}</strong><span>发行起始日</span></>
  if (product.establishment_date) return <><strong>{product.establishment_date}</strong><span>成立日</span></>
  return '--'
}

function ProductRow({ product }) {
  return (
    <tr>
      <td><strong>{product.name}</strong><span>{product.code}</span></td>
      <td>{product.manager || '--'}</td>
      <td>{product.risk_label || '--'}</td>
      <td>{product.status_label || '--'}</td>
      <td><strong>{product.currency_group || '待补币种'}</strong><span>{product.currency_label || '--'}</span></td>
      <td>{product.income_unit == null ? '--' : Number(product.income_unit).toFixed(5)}</td>
      <td>{product.theoretical_income_rate_text || '--'}</td>
      <td>{formatRate(product.income_rate, product.income_rate_text)}</td>
      <td><RateComparison product={product} /></td>
      <td>{product.nav == null ? '--' : Number(product.nav).toFixed(6)}</td>
      <td>{product.nav_date || '--'}</td>
      <td><ProductDate product={product} /></td>
    </tr>
  )
}

function App() {
  const [products, setProducts] = useState([])
  const [filteredCount, setFilteredCount] = useState(0)
  const [summary, setSummary] = useState(null)
  const [loading, setLoading] = useState(true)
  const [refreshing, setRefreshing] = useState(false)
  const [error, setError] = useState('')
  const [search, setSearch] = useState('')
  const [risks, setRisks] = useState([])
  const [statuses, setStatuses] = useState([])
  const [currencies, setCurrencies] = useState([])
  const [minIncomeUnit, setMinIncomeUnit] = useState('')
  const [minIncomeRate, setMinIncomeRate] = useState('')
  const [maxIncomeRateGapPp, setMaxIncomeRateGapPp] = useState('')

  async function loadProducts({ showLoading = true } = {}) {
    if (showLoading) setLoading(true)
    setError('')
    try {
      const query = new URLSearchParams({ limit: '300' })
      if (search) query.set('search', search)
      if (risks.length) query.set('risk', risks.join(','))
      if (statuses.length) query.set('status', statuses.join(','))
      if (currencies.length) query.set('currency', currencies.join(','))
      if (minIncomeUnit) query.set('minIncomeUnit', minIncomeUnit)
      if (minIncomeRate) query.set('minIncomeRate', minIncomeRate)
      if (maxIncomeRateGapPp) query.set('maxIncomeRateGapPp', maxIncomeRateGapPp)
      const response = await fetch(`/api/products?${query}`)
      const payload = await response.json()
      if (!response.ok) throw new Error(payload.error || '读取产品列表失败。')
      setProducts(payload.items ?? [])
      setFilteredCount(payload.filteredCount ?? 0)
      setSummary(payload.summary ?? null)
    } catch (loadError) {
      setError(loadError instanceof Error ? loadError.message : '读取产品列表失败。')
    } finally {
      if (showLoading) setLoading(false)
    }
  }

  async function refreshProducts() {
    setRefreshing(true)
    setError('')
    try {
      const response = await fetch('/api/refresh', { method: 'POST' })
      const payload = await response.json()
      if (!response.ok) throw new Error(payload.message || '刷新全量清单失败。')
      await loadProducts({ showLoading: false })
    } catch (refreshError) {
      setError(refreshError instanceof Error ? refreshError.message : '刷新全量清单失败。')
    } finally {
      setRefreshing(false)
    }
  }

  function resetFilters() {
    setSearch('')
    setRisks([])
    setStatuses([])
    setCurrencies([])
    setMinIncomeUnit('')
    setMinIncomeRate('')
    setMaxIncomeRateGapPp('')
  }

  useEffect(() => {
    const timer = window.setTimeout(() => void loadProducts(), 180)
    return () => window.clearTimeout(timer)
    // The filter values above intentionally define when the debounced request reruns.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [search, risks, statuses, currencies, minIncomeUnit, minIncomeRate, maxIncomeRateGapPp])

  return (
    <main className="app-shell">
      <section className="hero-panel">
        <div className="hero-copy">
          <p className="eyebrow">中信理财产品清单</p>
          <h1>基础筛选版</h1>
          <p className="lead">保留全量网页抓取和详情补全数据，页面先回到轻量清单浏览。</p>
          <div className="hero-stats">
            <span><strong>{formatNumber(summary?.productCount)}</strong> 全量产品</span>
            <span><strong>{formatNumber(summary?.incomeCount)}</strong> 有收益数据</span>
          </div>
        </div>
        <div className="refresh-box">
          <p>最近同步</p>
          <strong>{summary?.latestSync?.fetched_at?.replace('T', ' ').replace('Z', ' UTC') || '尚未同步'}</strong>
          <button type="button" className="primary-btn" onClick={() => void refreshProducts()} disabled={refreshing}>
            {refreshing ? '正在抓取全量清单...' : '刷新全量清单'}
          </button>
        </div>
      </section>

      <section className="panel filter-panel">
        <div className="section-head">
          <div><p className="eyebrow">筛选</p><h2>基础条件</h2></div>
          <button type="button" className="text-btn" onClick={resetFilters}>清空筛选</button>
        </div>
        <div className="filter-groups">
          <MultiSelect label="风险等级（多选）" options={RISK_OPTIONS} values={risks} onChange={setRisks} />
          <MultiSelect label="产品状态（多选）" options={STATUS_OPTIONS} values={statuses} onChange={setStatuses} />
          <MultiSelect label="计价币种（多选）" options={CURRENCY_OPTIONS} values={currencies} onChange={setCurrencies} />
        </div>
        <div className="filter-grid">
          <label>
            <span>搜索产品代码、名称或管理机构</span>
            <input value={search} onChange={(event) => setSearch(event.target.value)} placeholder="例如 HXTT34I、中银理财" />
          </label>
          <label>
            <span>万份收益大于等于</span>
            <input type="number" min="0" step="0.00001" value={minIncomeUnit} onChange={(event) => setMinIncomeUnit(event.target.value)} placeholder="例如 0.40" />
          </label>
          <label>
            <span>7日年化大于等于（%）</span>
            <input type="number" min="0" step="0.01" value={minIncomeRate} onChange={(event) => setMinIncomeRate(event.target.value)} placeholder="例如 2.00" />
          </label>
          <label>
            <span>理论与实际年化差距小于等于（百分点）</span>
            <input type="number" min="0" step="0.01" value={maxIncomeRateGapPp} onChange={(event) => setMaxIncomeRateGapPp(event.target.value)} placeholder="例如 0.10" />
          </label>
        </div>
        {error ? <p className="error-text">{error}</p> : null}
      </section>

      <section className="panel">
        <div className="section-head">
          <div><p className="eyebrow">产品列表</p><h2>匹配 {formatNumber(filteredCount)} 条，当前显示前 {formatNumber(products.length)} 条</h2></div>
        </div>
        <div className="table-wrap">
          <table>
            <thead><tr><th>产品</th><th>管理机构</th><th>风险</th><th>状态</th><th>币种</th><th>万份收益</th><th>理论7日年化</th><th>实际7日年化</th><th>差距对比</th><th>最新净值</th><th>净值日期</th><th>发行/成立日</th></tr></thead>
            <tbody>
              {loading ? <tr><td colSpan="12">正在筛选...</td></tr> : products.length === 0 ? <tr><td colSpan="12">没有符合全部条件的产品。</td></tr> : products.map((product) => <ProductRow key={product.code} product={product} />)}
            </tbody>
          </table>
        </div>
      </section>
    </main>
  )
}

export default App
