-- Trừ kho nguyên tử cho flash sale: kiểm tra + trừ + ghi nhận người mua trong MỘT bước
-- KEYS[1] = tồn kho, KEYS[2] = set người đã mua ; ARGV[1] = userId, ARGV[2] = số lượng
-- trả về: >= 0 số còn lại | -1 hết hàng | -2 đã mua rồi
if redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 1 then
  return -2
end
local stock = tonumber(redis.call('GET', KEYS[1]) or '0')
local qty = tonumber(ARGV[2])
if stock < qty then
  return -1
end
redis.call('DECRBY', KEYS[1], qty)
redis.call('SADD', KEYS[2], ARGV[1])
return stock - qty
