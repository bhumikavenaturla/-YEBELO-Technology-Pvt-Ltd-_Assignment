import { useEffect, useState, useRef } from 'react';
import dynamic from 'next/dynamic';
import useSWR from 'swr';

const Line = dynamic(() => import('react-chartjs-2').then(m => m.Line), { ssr: false });

type RsiMsg = {
  token: string;
  timestamp: string;
  rsi: number;
};

export default function Dashboard() {
  const [selectedToken, setSelectedToken] = useState<string>('tokenA');
  const [rsiPoints, setRsiPoints] = useState<RsiMsg[]>([]);
  const eventRef = useRef<EventSource | null>(null);

  useEffect(() => {
    if (eventRef.current) return;
    const es = new EventSource('http://localhost:4000/events');
    es.onmessage = (e) => {
      try {
        const parsed = JSON.parse(e.data) as RsiMsg;
        setRsiPoints(prev => {
          const next = prev.concat(parsed).filter(p => p.token === selectedToken);
          return next.slice(-100);
        });
      } catch (err) {
        console.error(err);
      }
    };
    eventRef.current = es;
    return () => { es.close(); eventRef.current = null; };
  }, [selectedToken]);

  const rsiForSelected = rsiPoints.filter(p => p.token === selectedToken);
  const labels = rsiForSelected.map(p => new Date(p.timestamp).toLocaleTimeString());
  const values = rsiForSelected.map(p => p.rsi);

  return (
    <div style={{ padding: 20, fontFamily: 'system-ui' }}>
      <h1>Pump.fun Trading Dashboard</h1>
      <div style={{ marginBottom: 12 }}>
        <label>Token: </label>
        <select value={selectedToken} onChange={(e) => setSelectedToken(e.target.value)}>
          <option value="tokenA">tokenA</option>
          <option value="tokenB">tokenB</option>
          <option value="tokenC">tokenC</option>
          <option value="tokenD">tokenD</option>
          <option value="tokenE">tokenE</option>
        </select>
      </div>

      <div style={{ maxWidth: 800 }}>
        <h3>RSI</h3>
        <Line data={{
          labels,
          datasets: [{ label: 'RSI', data: values, fill: false }]
        }} />
        <div style={{ marginTop: 8 }}>
          <strong>Latest RSI:</strong> {values.length ? values[values.length-1].toFixed(2) : '—'}
        </div>
      </div>
    </div>
  );
}
