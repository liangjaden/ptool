package iyuu

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strings"

	log "github.com/sirupsen/logrus"

	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
)

type IyuuApiSite struct {
	Id            int64  `json:"id"`
	Site          string `json:"site"`
	Base_url      string `json:"base_url"`
	Nickname      string `json:"nickname"`      // "朋友" / "馒头"
	Download_page string `json:"download_page"` // torrent download url. params: {passkey}, {authkey}, {} (id)
	Is_https      int64  `json:"is_https"`      // 2 / 1 / 0
}

type IyuuApiRecommendSite struct {
	Id         int64  `json:"id"`
	Site       string `json:"site"`
	Nickname   string `json:"nickname"`
	Bind_check string `json:"bind_check"`
}

type IyuuApiResponse struct {
	Code int64  `json:"code"`
	Msg  string `json:"msg"`
	Data any    `json:"data"`
}

type IyuuApiReportExistingResponse struct {
	Code int64  `json:"code"`
	Msg  string `json:"msg"`
	Data struct {
		SidSha1 string `json:"sid_sha1"`
	} `json:"data"`
}

type IyuuApiReportExistingRequest struct {
	SidList []int64 `json:"sid_list"`
}

type IyuuApiSitesResponse struct {
	Code int64  `json:"code"`
	Msg  string `json:"msg"`
	Data struct {
		Sites []*IyuuApiSite `json:"sites"`
	} `json:"data"`
}

type IyuuGetRecommendSitesResponse struct {
	Code int64  `json:"code"`
	Msg  string `json:"msg"`
	Data struct {
		List []IyuuApiRecommendSite `json:"list"`
	} `json:"data"`
}

type IyuuApiHashResponse struct {
	Code int64  `json:"code"`
	Msg  string `json:"msg"`
	Data map[string]*struct {
		Torrent []IyuuTorrentInfoHash `json:"torrent"`
	} `json:"data"`
}

type IyuuTorrentInfoHash struct {
	Sid        int64  `json:"sid"`
	Torrent_id int64  `json:"torrent_id"`
	Info_hash  string `json:"info_hash"`
}

// Both numeric and quoted decimal IDs occur in IYUU responses.
func (r *IyuuTorrentInfoHash) UnmarshalJSON(b []byte) error {
	var wire struct {
		Sid  int64
		ID   json.Number `json:"torrent_id"`
		Hash string      `json:"info_hash"`
	}
	if err := json.Unmarshal(b, &wire); err != nil {
		return err
	}
	id, err := wire.ID.Int64()
	if err != nil || id <= 0 {
		return fmt.Errorf("invalid IYUU torrent_id")
	}
	*r = IyuuTorrentInfoHash{Sid: wire.Sid, Torrent_id: id, Info_hash: wire.Hash}
	return nil
}

const IYUU_VERSION = "8.3.24"
const MAX_INTOHASH_NUMBER = 200 // Match IYUUPlus v8.3.24 batch size

// https://doc.iyuu.cn/reference/reseed_index
func IyuuApiHash(token string, infoHashes []string, sid_sha1 string) (map[string][]IyuuTorrentInfoHash, error) {
	header := http.Header{}
	header.Set("Token", token)

	infoHashes = util.CopySlice(infoHashes)
	for i, infoHash := range infoHashes {
		infoHashes[i] = strings.ToLower(infoHash)
	}
	sort.Slice(infoHashes, func(i, j int) bool {
		return infoHashes[i] < infoHashes[j]
	})
	hash, _ := json.Marshal(&infoHashes)
	apiUrl := util.ParseRelativeUrl("/reseed/index/index", config.Get().GetIyuuDomain())

	data := url.Values{
		"sid_sha1":  {sid_sha1},
		"timestamp": {fmt.Sprint(util.Now())},
		"version":   {IYUU_VERSION},
		"hash":      {string(hash)},
		"sha1":      {util.Sha1(hash)},
	}
	var resData IyuuApiHashResponse
	err := util.PostUrlForJson(apiUrl, data, &resData, header, nil)
	log.Tracef("ApiInfoHash response err=%v", err)
	if err != nil {
		return nil, err
	}
	if resData.Code != 0 {
		return nil, fmt.Errorf("iyuu api error: code=%d, msg=%s", resData.Code, resData.Msg)
	}

	if resData.Data == nil {
		return nil, fmt.Errorf("missing IYUU lookup data")
	}
	result := map[string][]IyuuTorrentInfoHash{}
	for infoHash, data := range resData.Data {
		if data == nil {
			return nil, fmt.Errorf("null IYUU lookup record")
		}
		result[infoHash] = data.Torrent
	}
	return result, nil
}

// Get iyuu user profile.
// New profile api is undocumented (yet) in https://doc.iyuu.cn/.
// See: https://github.com/ledccn/iyuuplus-dev/commit/2bf34e2ab3824caf0939eb8081c8a9d3e97736b0 .
func IyuuApiUsersProfile(token string) (data map[string]any, err error) {
	err = util.FetchJson(util.ParseRelativeUrl("/reseed/users/profile", config.Get().GetIyuuDomain()), &data, nil,
		http.Header{
			"Token": []string{token},
		})
	return
}

// https://doc.iyuu.cn/reference/site_list
func IyuuApiSites(token string) ([]*IyuuApiSite, error) {
	var resData IyuuApiSitesResponse
	header := http.Header{}
	header.Set("Token", token)
	err := util.FetchJson(util.ParseRelativeUrl("/reseed/sites/index",
		config.Get().GetIyuuDomain()), &resData, nil, header)
	if err != nil {
		return nil, err
	}
	if resData.Code != 0 {
		return nil, fmt.Errorf("iyuu api error: code=%d, msg=%s", resData.Code, resData.Msg)
	}
	return resData.Data.Sites, nil
}

// https://doc.iyuu.cn/reference/site_report_existing
func IyuuApiReportExisting(token string, sites []*IyuuApiSite) (string, error) {
	header := http.Header{}
	header.Set("Token", token)
	reportExistingRequest := &IyuuApiReportExistingRequest{
		SidList: util.Map(sites, func(site *IyuuApiSite) int64 { return site.Id }),
	}
	var reportExistingResponse IyuuApiReportExistingResponse
	err := util.PostAndFetchJson(util.ParseRelativeUrl("/reseed/sites/reportExisting",
		config.Get().GetIyuuDomain()), reportExistingRequest, &reportExistingResponse, header, nil)
	if err != nil {
		return "", err
	}
	if reportExistingResponse.Code != 0 {
		return "", fmt.Errorf("iyuu api error: code=%d, msg=%s", reportExistingResponse.Code, reportExistingResponse.Msg)
	}
	return reportExistingResponse.Data.SidSha1, nil
}

// https://doc.iyuu.cn/reference/users_bind
func IyuuApiBind(token string, site string, sid int64, uid int64, passkey string) (any, error) {
	apiUrl := util.ParseRelativeUrl("/reseed/users/bind", config.Get().GetIyuuDomain())
	header := http.Header{}
	header.Set("Token", token)
	data := url.Values{
		"token":   {token},
		"site":    {site},
		"sid":     {fmt.Sprint(sid)}, // 新版验证依赖的sid字段 2024年4月24日
		"id":      {fmt.Sprint(uid)},
		"passkey": {util.Sha1String(passkey)},
	}
	var resData *IyuuApiResponse
	err := util.PostUrlForJson(apiUrl, data, &resData, header, nil)
	if err != nil {
		return nil, err
	}
	if resData == nil || resData.Code != 0 {
		return nil, fmt.Errorf("IYUU binding rejected; check account and token status")
	}
	return resData, nil
}

func IyuuApiGetRecommendSites() ([]IyuuApiRecommendSite, error) {
	apiUrl := util.ParseRelativeUrl("/reseed/sites/recommend", config.Get().GetIyuuDomain())

	var resData *IyuuGetRecommendSitesResponse
	err := util.FetchJson(apiUrl, &resData, nil, nil)
	if err != nil {
		return nil, err
	}
	if resData.Code != 0 {
		return nil, fmt.Errorf("iyuu api error: code=%d, msg=%s", resData.Code, resData.Msg)
	}
	return resData.Data.List, nil
}

func (site *IyuuApiSite) GetUrl() string {
	siteUrl := "https://"
	if site.Is_https == 0 {
		siteUrl = "http://"
	}
	siteUrl += site.Base_url
	if !strings.Contains(site.Base_url, "/") {
		siteUrl += "/"
	}
	return siteUrl
}

func (iyuuApiSite IyuuApiSite) ToSite() Site {
	return Site{
		Sid:          iyuuApiSite.Id,
		Name:         iyuuApiSite.Site,
		Nickname:     iyuuApiSite.Nickname,
		Url:          iyuuApiSite.GetUrl(),
		DownloadPage: iyuuApiSite.Download_page,
	}
}

func iyuuSiteMatchesLocal(iyuuSite Site, siteConfig *config.SiteConfigStruct) bool {
	if siteConfig == nil || iyuuSite.Sid <= 0 {
		return false
	}
	// An explicit SID is an ownership assertion. It also prevents an account
	// with the same URL/name from being selected for another IYUU account.
	if siteConfig.IyuuSID > 0 {
		return siteConfig.IyuuSID == iyuuSite.Sid
	}
	if siteConfig.Type == "piggo-api" {
		return iyuuSite.Name == "piggo"
	}
	if siteConfig.Url != "" && siteConfig.Url == iyuuSite.Url {
		return true
	}
	regInfo := site.GetConfigSiteReginfo(siteConfig.GetName())
	return regInfo != nil && (regInfo.Name == iyuuSite.Name || slices.Contains(regInfo.Aliases, iyuuSite.Name))
}

// ResolveIyuu2LocalSiteMap resolves IYUU account IDs to local site accounts.
// Automatic URL/name matching is accepted only when it yields one local
// account. Multiple local accounts require SiteConfigStruct.IyuuSID so a
// second account can never silently inherit the first account's credentials.
func ResolveIyuu2LocalSiteMap(iyuuSites []Site,
	localSites []*config.SiteConfigStruct) (map[int64]string, error) {
	result := map[int64]string{} // iyuu sid => local site name
	localToSID := map[string]int64{}
	for _, iyuuSite := range iyuuSites {
		if iyuuSite.Sid <= 0 {
			return nil, fmt.Errorf("invalid IYUU site SID")
		}
		var matches []*config.SiteConfigStruct
		for _, local := range localSites {
			if iyuuSiteMatchesLocal(iyuuSite, local) {
				matches = append(matches, local)
			}
		}
		if len(matches) > 1 {
			names := make([]string, 0, len(matches))
			for _, local := range matches {
				names = append(names, local.GetName())
			}
			return nil, fmt.Errorf("ambiguous IYUU site SID %d (%s): local accounts %s require iyuuSid", iyuuSite.Sid, iyuuSite.Name, strings.Join(names, ","))
		}
		if len(matches) == 0 {
			continue
		}
		local := matches[0]
		name := local.GetName()
		if previous, exists := localToSID[name]; exists && previous != iyuuSite.Sid {
			return nil, fmt.Errorf("local site %s matches multiple IYUU SIDs %d and %d; set iyuuSid explicitly", name, previous, iyuuSite.Sid)
		}
		if previous, exists := result[iyuuSite.Sid]; exists && previous != name {
			return nil, fmt.Errorf("IYUU site SID %d maps to multiple local accounts %s and %s", iyuuSite.Sid, previous, name)
		}
		localToSID[name] = iyuuSite.Sid
		result[iyuuSite.Sid] = name
	}
	return result, nil
}

// GenerateIyuu2LocalSiteMap preserves the historical map-only API for callers
// that cannot return an error. The xseed path uses ResolveIyuu2LocalSiteMap so
// an ambiguity fails closed before any client mutation.
func GenerateIyuu2LocalSiteMap(iyuuSites []Site,
	localSites []*config.SiteConfigStruct) map[int64]string {
	result, err := ResolveIyuu2LocalSiteMap(iyuuSites, localSites)
	if err != nil {
		log.Warnf("IYUU site mapping held: %v", err)
		return map[int64]string{}
	}
	return result
}
