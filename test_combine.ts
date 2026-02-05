import { combineLatest, firstValueFrom } from 'rxjs';

async function test() {
  console.log('Starting...');
  const o = combineLatest({});
  try {
    const v = await firstValueFrom(o);
    console.log('Value:', JSON.stringify(v));
  } catch (e) {
    console.error('Error:', e);
  }
}
test();
