package com.lab.kafkaredis.redis;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.springframework.data.geo.Distance;
import org.springframework.data.geo.Metrics;
import org.springframework.data.geo.Point;
import org.springframework.data.redis.connection.RedisGeoCommands.GeoSearchCommandArgs;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.domain.geo.GeoReference;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.Trace;

/** R08 – Geo: lưu toạ độ, tính khoảng cách, tìm địa điểm trong bán kính (tìm cửa hàng/tài xế gần nhất). */
@Component
public class R08GeoCase {

    static final String KEY = "lab:geo:hanoi";

    private static final Map<String, Point> PLACES = Map.of(
            "Hồ Gươm", new Point(105.8522, 21.0287),
            "Lăng Bác", new Point(105.8345, 21.0368),
            "Văn Miếu", new Point(105.8355, 21.0293),
            "Hồ Tây", new Point(105.8188, 21.0583),
            "Cầu Long Biên", new Point(105.8576, 21.0434),
            "Times City", new Point(105.8679, 20.9954),
            "Keangnam", new Point(105.7837, 21.0170),
            "Nhà hát Lớn", new Point(105.8576, 21.0243));

    private final StringRedisTemplate redis;

    public R08GeoCase(StringRedisTemplate redis) {
        this.redis = redis;
    }

    private void seed() {
        if (Boolean.FALSE.equals(redis.hasKey(KEY))) {
            redis.opsForGeo().add(KEY, PLACES);
        }
    }

    public List<Map<String, Object>> nearby(double lon, double lat, double km, int limit) {
        seed();
        var results = redis.opsForGeo().search(KEY,
                GeoReference.fromCoordinate(lon, lat),
                new Distance(km, Metrics.KILOMETERS),
                GeoSearchCommandArgs.newGeoSearchArgs().includeDistance().includeCoordinates().sortAscending().limit(limit));
        List<Map<String, Object>> out = new ArrayList<>();
        if (results != null) {
            results.forEach(r -> out.add(Map.of(
                    "name", r.getContent().getName(),
                    "km", Math.round(r.getDistance().getValue() * 100) / 100.0,
                    "lon", r.getContent().getPoint().getX(),
                    "lat", r.getContent().getPoint().getY())));
        }
        return out;
    }

    public Trace demo() {
        var t = new Trace("R08 – Geo");
        redis.delete(KEY);
        t.step("GEOADD " + KEY + " <8 địa điểm Hà Nội>", redis.opsForGeo().add(KEY, PLACES));
        t.step("GEODIST Hồ Gươm Hồ Tây km", redis.opsForGeo().distance(KEY, "Hồ Gươm", "Hồ Tây", Metrics.KILOMETERS));
        t.step("GEOPOS Văn Miếu", redis.opsForGeo().position(KEY, "Văn Miếu"));
        t.step("GEOHASH Lăng Bác", redis.opsForGeo().hash(KEY, "Lăng Bác"));
        t.step("GEOSEARCH FROMMEMBER Hồ Gươm BYRADIUS 2 km ASC",
                redis.opsForGeo().search(KEY, GeoReference.fromMember("Hồ Gươm"), new Distance(2, Metrics.KILOMETERS),
                        GeoSearchCommandArgs.newGeoSearchArgs().includeDistance().sortAscending())
                        .getContent().stream()
                        .map(r -> r.getContent().getName() + " (" + Math.round(r.getDistance().getValue() * 100) / 100.0 + " km)")
                        .toList());
        return t;
    }
}
