-- Giải phóng khoá chỉ khi token khớp (tránh xoá nhầm khoá của tiến trình khác)
-- KEYS[1] = khoá, ARGV[1] = token của người giữ
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
