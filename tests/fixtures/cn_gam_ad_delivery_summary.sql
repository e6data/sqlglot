WITH requests_data AS(
SELECT
  logdate
  , KeyPart
  , TimeUsec2
  , RequestedAdUnitSizes
  , market
  , Country
  , Region
  , CustomTargeting
  , DeviceCategory
  , AdUnitId
  , IsFilledRequest
  , IsCompanion
  , ServingRestriction
FROM silver_us_prod.gam.networkrequests
WHERE  (
      logdate BETWEEN DATE '$(vCYStart)' AND DATE '$(vCYEnd)'
)
  
  AND isvideofallbackrequest = false AND Region in (
  'California', 'Colorado', 'Connecticut', 'Utah', 'Virginia','Delaware', 'Indiana',
  'Iowa', 'Kentucky', 'Maryland', 'Michigan', 'Montana', 'Nebraska','New Hampshire',
  'New Jersey', 'Oregon', 'Rhode Island', 'Tennessee', 'Texas')
UNION ALL
SELECT
  logdate
  , KeyPart
  , TimeUsec2
  , RequestedAdUnitSizes
  , market
  , Country
  , Region
  , CustomTargeting
  , DeviceCategory
  , AdUnitId
  , IsFilledRequest
  , IsCompanion
  , ServingRestriction
FROM silver_us_prod.gam.networkbackfillrequests
WHERE  (
      logdate BETWEEN DATE '$(vCYStart)' AND DATE '$(vCYEnd)'
      )
  AND isvideofallbackrequest = false AND Region in (
  'California', 'Colorado', 'Connecticut', 'Utah', 'Virginia','Delaware', 'Indiana',
  'Iowa', 'Kentucky', 'Maryland', 'Michigan', 'Montana', 'Nebraska','New Hampshire',
  'New Jersey', 'Oregon', 'Rhode Island', 'Tennessee', 'Texas')
),

impressions_data AS(
SELECT
  logdate
  , market
  , KeyPart
  , TimeUsec2
  , CreativeSizeDelivered
  , ActiveViewEligibleCount
    , ActiveViewMeasurableCount
FROM silver_us_prod.gam.networkimpressions
WHERE
 (
      logdate BETWEEN DATE '$(vCYStart)' AND DATE '$(vCYEnd)'

)
  AND lineItemId <> 0 AND Region in (
  'California', 'Colorado', 'Connecticut', 'Utah', 'Virginia','Delaware', 'Indiana',
  'Iowa', 'Kentucky', 'Maryland', 'Michigan', 'Montana', 'Nebraska','New Hampshire',
  'New Jersey', 'Oregon', 'Rhode Island', 'Tennessee', 'Texas')
UNION ALL
SELECT
  logdate
  , market
  , KeyPart
  , TimeUsec2
  , CreativeSizeDelivered
  , ActiveViewEligibleCount
    , ActiveViewMeasurableCount
FROM silver_us_prod.gam.networkbackfillimpressions
WHERE  (
      logdate BETWEEN DATE '$(vCYStart)' AND DATE '$(vCYEnd)'

)
  AND lineItemId <> 0 AND Region in (
  'California', 'Colorado', 'Connecticut', 'Utah', 'Virginia','Delaware', 'Indiana',
  'Iowa', 'Kentucky', 'Maryland', 'Michigan', 'Montana', 'Nebraska','New Hampshire',
  'New Jersey', 'Oregon', 'Rhode Island', 'Tennessee', 'Texas')
),

active_view_data AS(
SELECT
  logdate
  , market
  , KeyPart
  , TimeUsec2
  , ActiveViewEligibleCount
  , ActiveViewMeasurableCount
  , ActiveViewViewableCount
FROM silver_us_prod.gam.networkactiveviews
WHERE (
      logdate BETWEEN DATE '$(vCYStart)' AND DATE '$(vCYEnd)'

)
and Region in (
  'California', 'Colorado', 'Connecticut', 'Utah', 'Virginia','Delaware', 'Indiana',
  'Iowa', 'Kentucky', 'Maryland', 'Michigan', 'Montana', 'Nebraska','New Hampshire',
  'New Jersey', 'Oregon', 'Rhode Island', 'Tennessee', 'Texas')
UNION ALL
SELECT
  logdate
  , market
  , KeyPart
  , TimeUsec2
  , ActiveViewEligibleCount
  , ActiveViewMeasurableCount
  , ActiveViewViewableCount
FROM silver_us_prod.gam.networkbackfillactiveviews
WHERE (
      logdate BETWEEN DATE '$(vCYStart)' AND DATE '$(vCYEnd)'

)
AND Region in (
  'California', 'Colorado', 'Connecticut', 'Utah', 'Virginia','Delaware', 'Indiana',
  'Iowa', 'Kentucky', 'Maryland', 'Michigan', 'Montana', 'Nebraska','New Hampshire',
  'New Jersey', 'Oregon', 'Rhode Island', 'Tennessee', 'Texas')
),

ad_unit_data AS(
SELECT
  brand
  , market
  , ad_type
  , id
FROM (WITH gam_core_brands AS (
  SELECT
      gam_brand_map.gam_brand_key
    , gam_brand_map.brand_key
    , lkp_brand.brand_name
  FROM VALUES
      ('voguebusiness', 'brd_vgb')
    , ('glamour', 'brd_glm')
    , ('wired', 'brd_wrd')
    , ('teenvogue', 'brd_tvg')
    , ('allure', 'brd_all')
    , ('arch', 'brd_ad')
    , ('ad', 'brd_ad')
    , ('architecturaldigest', 'brd_ad')
    , ('archdigest', 'brd_ad')
    , ('vanityfair', 'brd_vaf')
    , ('vanity', 'brd_vaf')
    , ('bonapp', 'brd_bon')
    , ('epi', 'brd_epi')
    , ('them', 'brd_thm')
    , ('self', 'brd_slf')
    , ('style', 'brd_sty')
    , ('ars', 'brd_ars')
    , ('newyorker', 'brd_tny')
    , ('pitchfork', 'brd_p4k')
    , ('lacucinaitaliana', 'brd_lci')
    , ('houseandgarden', 'brd_hag')
    , ('tatler', 'brd_tat')
    , ('vogue', 'brd_vge')
    , ('girl', 'brd_vgg')
    , ('cnt', 'brd_cnt')
    , ('cntraveler', 'brd_cnt')
    , ('cntraveller', 'brd_cnt')
    , ('gq', 'brd_gqm')
    , ('brides', 'brd_brd')
    , ('lenny', 'brd_lly')
    , ('worldofinteriors', 'brd_woi')
    AS gam_brand_map(gam_brand_key, brand_key)
  LEFT JOIN gold_us_prod.core.lkp_brand lkp_brand USING(brand_key)
),
gam_core_markets AS (
  SELECT
      gam_market_map.gam_market_key
    , gam_market_map.market_key
    , lkp_market.market_name
  FROM VALUES
      ('conde', 'mkt_usa')
    , ('it', 'mkt_ita')
    , ('cni', 'mkt_gbr')
    , ('uk', 'mkt_gbr')
    , ('mx', 'mkt_mex')
    , ('jp', 'mkt_jpn')
    , ('in', 'mkt_ind')
    , ('de', 'mkt_deu')
    , ('fr', 'mkt_fra')
    , ('ru', 'mkt_rus')
    , ('es', 'mkt_esp')
    , ('tw', 'mkt_twn')
    , ('me', 'mkt_meast')
    AS gam_market_map(gam_market_key, market_key)
  LEFT JOIN gold_us_prod.core.lkp_market lkp_market USING(market_key)
)

SELECT
    * EXCEPT(market)
  , market AS network
  , brand_name AS brand
  , brand_name
  , brand_key
  , market_name AS market
  , market_name
  , market_key
  , CASE
      WHEN cardinality(parentpath) > 1 AND CONTAINS(parentpath[1].adunitcode, '.native') THEN 'native'
      WHEN cardinality(parentpath) > 2 AND CONTAINS(parentpath[2].adunitcode, 'player') THEN 'video'
      ELSE 'display' END AS ad_type
FROM silver_us_prod.gam.ad_units
-- Map adunit1 to possible brand and markets.
-- Split by ".", "-", "_" and check in first or second position for each to account for legacy naming patterns
LEFT JOIN gam_core_brands gcb ON
  array_contains(
    array(
      CASE WHEN cardinality(parentpath) > 1 THEN try_element_at(split(lower(parentpath[1].adunitcode), '[.]'), 2) ELSE '' END,
      CASE WHEN cardinality(parentpath) > 1 THEN try_element_at(split(lower(parentpath[1].adunitcode), '[.]'), 1) ELSE '' END,
      CASE WHEN cardinality(parentpath) > 1 THEN try_element_at(split(lower(parentpath[1].adunitcode), '[-]'), 2) ELSE '' END,
      CASE WHEN cardinality(parentpath) > 1 THEN try_element_at(split(lower(parentpath[1].adunitcode), '[-]'), 1) ELSE '' END,
      CASE WHEN cardinality(parentpath) > 1 THEN try_element_at(split(lower(parentpath[1].adunitcode), '[_]'), 2) ELSE '' END,
      CASE WHEN cardinality(parentpath) > 1 THEN try_element_at(split(lower(parentpath[1].adunitcode), '[_]'), 1) ELSE '' END
    ),
    gcb.gam_brand_key
  )
LEFT JOIN gam_core_markets gcm ON
  array_contains(
    array(
      CASE WHEN cardinality(parentpath) > 1 THEN try_element_at(split(lower(parentpath[1].adunitcode), '[.]'), 2) ELSE '' END,
      CASE WHEN cardinality(parentpath) > 1 THEN try_element_at(split(lower(parentpath[1].adunitcode), '[.]'), 1) ELSE '' END,
      CASE WHEN cardinality(parentpath) > 1 THEN try_element_at(split(lower(parentpath[1].adunitcode), '[-]'), 2) ELSE '' END,
      CASE WHEN cardinality(parentpath) > 1 THEN try_element_at(split(lower(parentpath[1].adunitcode), '[-]'), 1) ELSE '' END,
      CASE WHEN cardinality(parentpath) > 1 THEN try_element_at(split(lower(parentpath[1].adunitcode), '[_]'), 2) ELSE '' END,
      CASE WHEN cardinality(parentpath) > 1 THEN try_element_at(split(lower(parentpath[1].adunitcode), '[_]'), 1) ELSE '' END
    ),
    gcm.gam_market_key
  )
) AS gam_adunits
),



gam_data AS(
SELECT
  rd.logdate AS date
  , au.brand
  , au.market
  , Country
  , Region
 /* , CASE
      WHEN DeviceCategory = 'Smartphone' THEN 'mobile'
      WHEN DeviceCategory = 'Tablet' THEN 'tablet'
      WHEN DeviceCategory = 'Desktop' THEN 'desktop'
      ELSE 'other'
    END AS device_category*/
  , servingRestriction AS serving_restriction
  , CASE
      WHEN (CreativeSizeDelivered Like 'V%') THEN 'Video'
      WHEN size(array_intersect(RequestedAdUnitSizes, array('640x480','480x360','640x360','480x361','680x361'))) = 0
          AND size(array_intersect(RequestedAdUnitSizes, array('300x250','320x50','300x600','728x90','970x250','300x50','9x1','9x2','9x3'))) > 0
        THEN 'Commercial_Display'
      ELSE 'Other_Display'
    END AS impression_type
  , ad_type as derived_ad_type
  , case when try_element_at(CustomTargeting, 'cn_metrics') like '%cmp_onetrust%' then 'onetrust'
         when try_element_at(CustomTargeting, 'cn_metrics') like '%cmp_ethyca%' then 'ethyca'
    else Null end as consent_platform
  , COUNT(DISTINCT rd.KeyPart) AS requests
  , MAX(CASE WHEN rd.IsFilledRequest = false AND rd.IsCompanion = false THEN 1 ELSE 0 END) AS unfilled_impressions
  , COUNT(DISTINCT imps.KeyPart) AS impressions
  , COUNT(DISTINCT CASE
      WHEN (imps.ActiveViewMeasurableCount = 1 AND (av.ActiveViewMeasurableCount IS NULL OR av.ActiveViewMeasurableCount = 0)) THEN imps.KeyPart
      WHEN (imps.ActiveViewMeasurableCount = 0 AND av.ActiveViewMeasurableCount = 1) THEN imps.KeyPart
     END) AS measurable_impressions
  , COUNT(DISTINCT CASE WHEN av.ActiveViewViewableCount = 1 THEN imps.KeyPart END) AS viewable_impressions
FROM requests_data rd
  LEFT JOIN impressions_data imps USING (KeyPart, TimeUsec2)
  LEFT JOIN active_view_data av USING (KeyPart, TimeUsec2)
  LEFT JOIN ad_unit_data au ON rd.AdUnitId = au.id
GROUP BY all
)

SELECT
  date
  , brand as Brand
  , market as Market
  , Country
  , Region
 -- , consent_platform as Consent_Platform
  , serving_restriction as Serving_Restriction
  , SUM(requests) AS requests
  , SUM(unfilled_impressions) AS unfilled_impressions
  , SUM(impressions) AS impressions
  , SUM(measurable_impressions) AS measurable_impressions
  , SUM(viewable_impressions) AS viewable_impressions
FROM gam_data
GROUP BY All;
