import { tx } from '../shared/db.ts';
import { enqueue } from '../shared/outbox.ts';
import { stockEvent } from './stock.ts';
import { log } from '../shared/log.ts';

const PRODUCTS: [string, number][] = [
  ['Kaju Katli 500g', 54900], ['Soan Papdi 400g', 15900], ['Gulab Jamun Tin 1kg', 24900], ['Motichoor Laddu 500g', 29900],
  ['Dry Fruit Gift Box', 89900], ['Dark Chocolate Hamper', 64900], ['Clay Diyas, Pack of 12', 9900], ['LED String Lights 10m', 29900],
  ['Rangoli Colours, Set of 10', 14900], ['Scented Candles, Pack of 4', 34900], ['Marigold Garland 5ft', 7900], ['Cow Ghee 1L', 62900],
  ['Basmati Rice 5kg', 74900], ['Saffron 1g', 39900], ['Camphor 100g', 11900], ['Incense Sticks, Pack of 6', 9900],
  ['Sparkling Juice 750ml', 19900], ['Party Snack Mix 1kg', 32900], ['Paper Lantern, Pack of 3', 24900], ['Silver Coin 10g', 119900],
];

/** 500 stores x 20 products x 5 units = the 50,000 unit drop. */
export async function seed(): Promise<void> {
  const n = await tx(async (c) => {
    if ((await c.query('SELECT 1 FROM stock LIMIT 1')).rowCount) return 0;
    await c.query(`INSERT INTO stores SELECT 'store-' || lpad(n::text, 3, '0'), 'Blinkut Dark Store ' || n,
      12.83 + (n % 25) * 0.012, 77.46 + (n / 25) * 0.014 FROM generate_series(1, 500) n`);
    await c.query(`INSERT INTO products SELECT 'prod-' || lpad(n::text, 2, '0'), name, price FROM unnest($1::text[], $2::int[]) WITH ORDINALITY AS t(name, price, n)`,
      [PRODUCTS.map((p) => p[0]), PRODUCTS.map((p) => p[1])]);
    await c.query('INSERT INTO stock (store_id, product_id, total, available) SELECT store_id, product_id, 5, 5 FROM stores CROSS JOIN products');
    const { rows } = await c.query(`SELECT s.*, p.name AS product_name, p.price_paise, st.name AS store_name, st.lat, st.lng
      FROM stock s JOIN products p USING (product_id) JOIN stores st USING (store_id) ORDER BY 1, 2`);
    for (let i = 0; i < rows.length; i += 2000) await enqueue(c, rows.slice(i, i + 2000).map(stockEvent));
    return rows.length;
  });
  if (n) log.info('seeded stock', { rows: n });
}
